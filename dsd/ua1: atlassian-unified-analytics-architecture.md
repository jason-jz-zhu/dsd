# Atlassian Unified Analytics Architecture

## 1) **Assumptions & Constraints**

- **Scale**: 10,000+ enterprise customers, 500M+ monthly active users across products
- **Data Volume**: 10TB/day raw events, 500GB/day CDC, growing 40% YoY
- **Latency Requirements**: Near real-time (< 1 min) for operational metrics, < 5 sec for cached dashboards
- **Cloud Platform**: AWS primary, multi-region (us-east-1, eu-west-1, ap-southeast-2)
- **Compliance**: SOC2, GDPR, CCPA, ISO 27001, customer data residency requirements
- **Budget**: Target < $0.50 per active user per month for analytics infrastructure
- **Existing Systems**: PostgreSQL (Jira/Confluence), MongoDB (Trello), DynamoDB (new services)
- **Team Size**: 50 data engineers, 20 analytics engineers, 100+ data consumers

## 2) **Requirements**

**Functional Requirements:**
- Unified analytics across Jira, Confluence, Trello, Bitbucket, Opsgenie
- Real-time operational dashboards (incidents, deployments, user activity)
- Historical trend analysis and forecasting
- Customer-facing analytics APIs and embeddable dashboards
- ML features for recommendations and anomaly detection
- Cross-product user journey analytics

**Non-Functional Requirements:**
- 99.9% uptime SLO for analytics APIs
- < 1 minute data freshness for critical events
- 7 years data retention (hot: 1 year, warm: 2 years, cold: 4 years)
- Row-level security per tenant
- < $5M/year infrastructure cost
- GDPR right-to-erasure within 30 days

## 3) **High-Level Architecture**

The architecture employs a Lambda-style approach combining batch and streaming paths into a unified lakehouse. Real-time events flow through Kafka/Kinesis into Flink for stream processing, while CDC and batch data are ingested via DMS/Airflow into S3-based Delta Lake. Both paths converge in a medallion architecture (Bronze→Silver→Gold) with Databricks as the compute layer, Redshift for OLAP workloads, and a semantic layer (dbt + Cube.js) ensuring consistent metrics across all consumers.

```
[Jira/Confluence PG] [Trello MongoDB] [Apps Events] [SaaS APIs]
        |                  |              |            |
    (DMS CDC)         (Debezium)    (SDK/Kinesis)  (Fivetran)
         \                |              /            /
          \            [Kafka]          /            /
           \              |            /            /
            +--->[S3 Bronze Landing]<--+           /
                         |                        /
                  [Delta Lake Bronze]<-----------+
                         |
                 [Databricks/EMR Spark]
                    /          \
        [Silver Layer]      [Feature Store]
             |                    |
        [Gold Layer]          [ML Platform]
             |
      +------+------+
      |            |
  [Redshift]  [OpenSearch]
      |            |
  [Cube.js]   [Grafana]
      |
 [Analytics APIs]
      |
 [Customer Portal]
```

## 4) **Ingestion Strategy (Batch vs Streaming; ETL vs ELT)**

**Hybrid Approach: Streaming-first with batch reconciliation (ELT pattern)**

**Real-time Path (< 1 minute latency):**
- **Event Streaming**: Kinesis Data Streams (1000 shards) with client SDKs
  - Partition key: `tenant_id:event_type` for tenant isolation
  - Deduplication: Event UUID + 24hr sliding window in DynamoDB
  - Token bucket rate limiter: 10K events/sec per tenant
  - Backpressure: Exponential backoff + DLQ for overflow
  - Exactly-once: Idempotent writes with transaction IDs

**CDC Pipeline:**
- **Debezium** on Kafka Connect for PostgreSQL/MySQL
- **DMS** for managed CDC with transformation rules
- Tombstone events for GDPR deletions
- Schema registry (Confluent) for backward compatibility

**Batch Ingestion:**
- **File Landing**: S3 with `s3://analytics/landing/{source}/{yyyy}/{mm}/{dd}/{hh}/` structure
- Small file mitigation: Kinesis Firehose buffering (128MB or 5 min)
- API polling: Distributed with Apache Airflow, cursor-based pagination

## 5) **Storage Design (Lake, Warehouse, Lakehouse)**

**Lakehouse Architecture with Delta Lake**

**Medallion Architecture:**
```
Bronze (Raw): s3://analytics-lake/bronze/{source}/{table}/{year}/{month}/{day}/
- Schema-on-read, raw JSON/Avro
- 90-day retention, then archive to Glacier

Silver (Cleansed): s3://analytics-lake/silver/{domain}/{entity}/{year}/{month}/{day}/
- Schema-enforced Delta tables
- Deduped, validated, conformed types
- Partitioned by date, Z-ordered by tenant_id

Gold (Business): s3://analytics-lake/gold/{domain}/{aggregate}/
- Pre-aggregated facts and dimensions
- Star schema with slow-changing dimensions (SCD Type 2)
- Materialized views for common queries
```

**Partitioning Strategy:**
- **Primary**: Date (`yyyy-mm-dd`) for time-series queries
- **Secondary**: `tenant_id` for multi-tenancy
- **Clustering**: Z-order on `(tenant_id, user_id)` for point lookups
- **File Optimization**: Target 256MB Parquet files, daily compaction

**Data Modeling:**
```sql
-- Fact table
CREATE TABLE gold.fact_user_activity (
    activity_id BIGINT,
    tenant_id INT,
    user_id BIGINT,
    product_id INT,
    activity_type VARCHAR(50),
    activity_timestamp TIMESTAMP,
    session_id VARCHAR(128),
    properties MAP<STRING, STRING>,
    dt DATE
) USING DELTA
PARTITIONED BY (dt)
CLUSTERED BY (tenant_id, user_id) INTO 200 BUCKETS;

-- Dimension table
CREATE TABLE gold.dim_tenant (
    tenant_key BIGINT,
    tenant_id INT,
    tenant_name VARCHAR(255),
    plan_type VARCHAR(50),
    region VARCHAR(20),
    valid_from DATE,
    valid_to DATE,
    is_current BOOLEAN
) USING DELTA;
```

## 6) **Processing & Orchestration**

**Stream Processing (Apache Flink on EMR):**
- **Windowing**: 1-min tumbling windows for real-time aggregations
- **Watermarks**: 30-second late arrival tolerance
- **State Management**: RocksDB with S3 checkpointing every 5 minutes
- **Out-of-order handling**: Event-time processing with buffering

**Batch Processing (Databricks/EMR Spark):**
```python
# Daily Silver layer processing
@dlt.table(
    name="silver_user_events",
    partition_cols=["dt"],
    table_properties={"quality": "silver"}
)
@dlt.expect_or_drop("valid_tenant", "tenant_id IS NOT NULL")
@dlt.expect_or_drop("valid_timestamp", "event_timestamp > '2020-01-01'")
def process_silver():
    return (
        spark.readStream.format("delta")
        .table("bronze.raw_events")
        .filter(col("_rescued_data").isNull())
        .withColumn("dt", to_date("event_timestamp"))
        .dropDuplicates(["event_id"])
    )
```

**Orchestration (Apache Airflow on MWAA):**
- **SLA**: Critical paths < 2 hours, standard < 6 hours
- **Triggers**: Time-based (hourly/daily) + event-driven (S3 sensors)
- **Atomic loads**: Write to staging → validate → atomic MERGE

## 7) **Governance, Security, Quality**

**Data Catalog & Lineage:**
- **AWS Glue Data Catalog** with automated crawlers
- **DataHub** for cross-system lineage tracking
- **dbt** for transformation documentation and testing
- Ownership tagged at table level with Slack alerts

**Security:**
- **Encryption**: SSE-KMS for S3, TLS 1.3 in transit
- **IAM**: Least privilege with temporary credentials (STS)
- **Network**: PrivateLink endpoints, no public S3 access
- **Tenant Isolation**: Row-level security filters in Redshift/Databricks

**Data Quality Framework:**
```python
# Great Expectations suite
validation_suite = {
    "expect_column_values_to_not_be_null": ["tenant_id", "user_id"],
    "expect_column_values_to_be_between": {
        "column": "event_timestamp",
        "min_value": "now() - interval '7 days'",
        "max_value": "now() + interval '1 hour'"
    },
    "expect_table_row_count_to_be_between": {
        "min_value": "yesterday_count * 0.8",
        "max_value": "yesterday_count * 1.5"
    }
}
```

**Compliance:**
- **GDPR**: Crypto-shredding with tenant-specific keys
- **Data Residency**: Regional S3 buckets with replication rules
- **Audit Logs**: CloudTrail + custom access logs to Splunk

## 8) **Scalability, Performance & Cost**

**Horizontal Scaling:**
- **Kinesis**: Auto-scaling 100-2000 shards based on throughput
- **Kafka**: 50 brokers, 3x replication, rack-aware placement
- **Spark**: EMR managed scaling 10-500 nodes
- **Redshift**: RA3 nodes with Concurrency Scaling

**Performance Optimization:**
- **Partitioning**: Reduce scan by 95% with date partitions
- **Caching**: Redshift result caching + Redis for API layer
- **Materialized Views**: Top 100 queries pre-computed hourly
- **File Optimization**: Daily OPTIMIZE with ZORDER, target 256MB files
- **Compression**: Zstandard for 70% reduction

**Cost Optimization:**
- **Storage Tiering**: S3 Intelligent-Tiering saves 40%
- **Spot Instances**: 70% of EMR compute on Spot
- **Reserved Capacity**: 3-year RIs for Redshift/RDS
- **Query Optimization**: Workload management queues, query monitoring rules

## 9) **Design Trade-offs & Principles**

- **Lambda vs Kappa**: Lambda chosen for reconciliation capability despite complexity
- **Consistency vs Availability**: Eventually consistent with 5-min reconciliation window
- **Cost vs Performance**: Pre-aggregation for 80% queries, on-demand for long-tail
- **Managed vs Self-hosted**: Managed services (MWAA, MSK, Redshift) for reduced ops
- **Centralized vs Federated**: Hybrid with central platform + domain ownership
- **Push vs Pull**: Push for real-time, pull for batch to manage load

## 10) **Fault Tolerance & Ops Runbook**

| Failure | Protection | Operator Action |
| --- | --- | --- |
| Kinesis throttling | Exponential backoff + DLQ | Scale shards via API |
| Kafka broker failure | RF=3, min.insync=2 | Auto-healing, monitor lag |
| Spark job failure | 3 retries + checkpointing | Check logs, restart from checkpoint |
| Schema mismatch | Schema registry validation | Rollback, fix, republish |
| Data quality failure | Quarantine to DLQ | Investigate, fix upstream, reprocess |
| CDC lag > 5 min | Parallel readers | Scale DMS tasks |
| Redshift query timeout | WLM queues + timeout | Kill query, optimize, add node |
| Tenant data leak | Row-level security | Audit logs, revoke access |
| Region failure | Cross-region replication | Failover to DR region |

## 11) **Back-of-Envelope Estimations**

**Throughput:**
- Events: 10TB/day = 115 MB/s average, 500 MB/s peak
- Kinesis shards needed: 500 MB/s ÷ 1 MB/s per shard = 500 shards minimum
- Kafka partitions: 1000 partitions × 10 MB/s = 10 GB/s capacity

**Storage:**
- Raw: 10 TB/day × 365 × 3 years = 11 PB
- After compression (70%): 3.3 PB
- With replication (3x): 10 PB total
- Cost: 10 PB × $0.023/GB/month = $230K/month

**Compute:**
- Spark: 10TB daily ÷ 100 MB/s/core = 1000 core-hours/day
- EMR cost: 1000 hours × $0.10/hour = $100/day = $36K/year

## 12) **Service Mappings**

**AWS Primary Stack:**
- **Ingestion**: Kinesis Data Streams, MSK, DMS, Kinesis Firehose
- **Storage**: S3 (Delta Lake), DynamoDB (state), ElastiCache (cache)
- **Compute**: EMR (Spark/Flink), Databricks, Lambda (lightweight)
- **Analytics**: Redshift, Athena, OpenSearch
- **Orchestration**: MWAA (Airflow), Step Functions, EventBridge
- **Governance**: Glue Catalog, Lake Formation, CloudWatch, X-Ray
- **ML**: SageMaker Feature Store, SageMaker Pipelines
- **Visualization**: QuickSight, Grafana

**Cross-Cloud/Agnostic:**
- **Formats**: Delta Lake (primary), Iceberg (backup)
- **Processing**: Apache Spark, Apache Flink
- **Quality**: Great Expectations, dbt tests
- **Lineage**: DataHub, OpenLineage
- **Semantic**: dbt, Cube.js

## 13) **Deliverables**

### Architecture Summary (150 words)

Atlassian's unified analytics platform combines real-time streaming via Kinesis/Kafka with batch processing through Delta Lake on S3, implementing a Lambda architecture for both speed and accuracy. The system ingests 10TB daily from multiple sources (PostgreSQL, MongoDB, events) using CDC and streaming, processes through a medallion architecture (Bronze→Silver→Gold) with Databricks/EMR, and serves via Redshift for OLAP and APIs. Multi-tenancy is enforced through row-level security with tenant-specific encryption keys. The platform achieves <1 minute latency for critical metrics while maintaining 99.9% availability through multi-region deployment. Cost optimization through tiering, spot instances, and pre-aggregation keeps expenses under $0.50/user/month. Data governance includes automated quality checks, GDPR compliance via crypto-shredding, and comprehensive lineage tracking. External customer access is provided through secure APIs with tenant isolation and usage-based throttling. The architecture scales horizontally across all layers to support 10,000+ enterprise customers.

### ASCII Diagram

```
┌─────────────────────────────────── DATA SOURCES ───────────────────────────────────┐
│ [Jira PG] [Confluence PG] [Trello Mongo] [Bitbucket] [Mobile/Web Events] [APIs]    │
└────┬──────────┬──────────────┬──────────────┬────────────┬──────────────┬─────────┘
     │          │              │              │            │              │
     ▼          ▼              ▼              ▼            ▼              ▼
  [DMS CDC] [DMS CDC]    [Debezium]    [Git Webhooks] [Kinesis SDK]  [Fivetran]
     │          │              │              │            │              │
     └──────────┴──────────────┴──────────────┴────────────┴──────────────┘
                                       │
                    ┌──────────────────┴──────────────────┐
                    │                                      │
                    ▼                                      ▼
            [Kafka/MSK Cluster]                  [Kinesis Streams]
                    │                                      │
     ┌──────────────┴──────────────┐       ┌─────────────┴──────────────┐
     ▼                              ▼       ▼                            ▼
[Flink Streaming]            [S3 Raw Landing]                   [Lambda Functions]
     │                              │                                    │
     └──────────────┬──────────────┴────────────────────────────────────┘
                    │
                    ▼
            [Delta Lake - Bronze]
                    │
            [Spark/Databricks]
                    │
        ┌───────────┴───────────┐
        ▼                       ▼
  [Silver Layer]         [Feature Store]
        │                       │
        ▼                       ▼
  [Gold Layer]           [ML Platform]
        │
  ┌─────┴─────┬──────────┬──────────┐
  ▼           ▼          ▼          ▼
[Redshift] [Athena] [OpenSearch] [APIs]
  │           │          │          │
  └─────┬─────┴──────────┴──────────┘
        │
        ▼
  [Semantic Layer - Cube.js]
        │
  ┌─────┴─────┬──────────┐
  ▼           ▼          ▼
[QuickSight] [APIs]  [Customer Portal]
```

### Table Schemas

```sql
-- Fact table for cross-product user activity
CREATE TABLE gold.fact_unified_activity (
    activity_id VARCHAR(128) NOT NULL,
    tenant_id INTEGER NOT NULL,
    user_id BIGINT NOT NULL,
    product_key INTEGER NOT NULL,
    activity_type_key INTEGER NOT NULL,
    activity_timestamp TIMESTAMP NOT NULL,
    activity_date DATE NOT NULL,
    session_id VARCHAR(128),
    page_views INTEGER,
    api_calls INTEGER,
    data_volume_kb DECIMAL(18,2),
    response_time_ms INTEGER,
    error_count INTEGER,
    properties SUPER,
    created_at TIMESTAMP DEFAULT SYSDATE,
    etl_batch_id VARCHAR(50)
) DISTSTYLE KEY
DISTKEY(tenant_id)
SORTKEY(activity_date, tenant_id, user_id)
PARTITION BY (activity_date);

-- Dimension table for products
CREATE TABLE gold.dim_product (
    product_key INTEGER NOT NULL PRIMARY KEY,
    product_id VARCHAR(50) NOT NULL,
    product_name VARCHAR(100) NOT NULL,
    product_category VARCHAR(50),
    product_family VARCHAR(50),
    is_premium BOOLEAN,
    valid_from DATE NOT NULL,
    valid_to DATE,
    is_current BOOLEAN DEFAULT TRUE
) DISTSTYLE ALL;

-- Dimension table for tenants with SCD Type 2
CREATE TABLE gold.dim_tenant (
    tenant_key BIGINT NOT NULL PRIMARY KEY,
    tenant_id INTEGER NOT NULL,
    tenant_name VARCHAR(255) NOT NULL,
    tenant_domain VARCHAR(255),
    plan_type VARCHAR(50),
    plan_tier VARCHAR(20),
    seat_count INTEGER,
    region VARCHAR(20),
    industry VARCHAR(100),
    company_size VARCHAR(20),
    created_date DATE,
    is_active BOOLEAN,
    valid_from TIMESTAMP NOT NULL,
    valid_to TIMESTAMP,
    is_current BOOLEAN DEFAULT TRUE,
    row_hash VARCHAR(64)
) DISTSTYLE ALL;

-- Aggregated daily metrics
CREATE TABLE gold.agg_daily_tenant_metrics (
    date DATE NOT NULL,
    tenant_id INTEGER NOT NULL,
    product_id VARCHAR(50) NOT NULL,
    active_users INTEGER,
    total_sessions INTEGER,
    total_page_views BIGINT,
    total_api_calls BIGINT,
    avg_session_duration_sec DECIMAL(10,2),
    error_rate DECIMAL(5,4),
    p50_response_ms INTEGER,
    p95_response_ms INTEGER,
    p99_response_ms INTEGER,
    data_volume_gb DECIMAL(18,4),
    cost_usd DECIMAL(18,4),
    PRIMARY KEY (date, tenant_id, product_id)
) DISTSTYLE KEY
DISTKEY(tenant_id)
SORTKEY(date, tenant_id);
```

### Partitioning/Clustering Plan

```yaml
Bronze Layer:
  Partitioning:
    - Primary: date (YYYY-MM-DD)
    - Secondary: hour (HH)
  File Organization:
    - Path: s3://bronze/{source}/{table}/year={yyyy}/month={mm}/day={dd}/hour={hh}/
    - Format: Parquet with Snappy compression

Silver Layer:
  Partitioning:
    - Primary: date (YYYY-MM-DD)
    - Secondary: tenant_id (hash into 100 buckets for large tenants)
  Clustering:
    - Z-ORDER BY (tenant_id, user_id) for user-centric queries
    - Z-ORDER BY (tenant_id, product_id) for product analytics
  File Optimization:
    - Target size: 256MB per file
    - Compaction: Daily at 02:00 UTC
    - Vacuum: Weekly on Sundays

Gold Layer:
  Partitioning:
    - Fact tables: date (YYYY-MM-DD)
    - Dimensions: No partitioning (broadcast join friendly)
  Distribution (Redshift):
    - Facts: DISTKEY on tenant_id
    - Dimensions: DISTSTYLE ALL
  Sort Keys:
    - Primary: date
    - Secondary: tenant_id, user_id
```

### DQ Checklist

```yaml
Critical Checks:
  - ✓ No NULL tenant_id (would break multi-tenancy)
  - ✓ No future timestamps (event_timestamp <= now() + 1 hour)
  - ✓ No duplicate events within 24-hour window
  - ✓ Valid UUID format for event_id
  - ✓ Tenant exists in dim_tenant table

Volume Checks:
  - ✓ Daily row count within 20% of 7-day average
  - ✓ No tenant with >10x average daily volume (potential attack)
  - ✓ File count per partition < 1000 (small file detection)

Schema Checks:
  - ✓ All required columns present
  - ✓ Data types match catalog definition
  - ✓ No _rescued_data columns populated (schema drift)
  - ✓ JSON properties parseable

Business Rules:
  - ✓ Session duration between 1 second and 24 hours
  - ✓ Page views per session < 10,000
  - ✓ API response time between 1ms and 60 seconds
  - ✓ User ID matches authenticated session

Compliance Checks:
  - ✓ PII fields properly hashed/encrypted
  - ✓ EU data in EU regions only
  - ✓ Retention policies applied (7-year max)
  - ✓ GDPR deletion requests processed within SLA
```

### Runbook Snippet

```yaml
Alerts Configuration:
  P1_DataFreshness:
    query: |
      SELECT MAX(event_timestamp) as last_event,
             DATEDIFF('minute', MAX(event_timestamp), GETDATE()) as minutes_behind
      FROM silver.user_events
      WHERE dt = CURRENT_DATE
    threshold: minutes_behind > 5
    action: Page on-call engineer

  P2_SchemaFailure:
    query: |
      SELECT COUNT(*) as failed_records
      FROM bronze.raw_events
      WHERE _rescued_data IS NOT NULL
      AND dt = CURRENT_DATE
    threshold: failed_records > 1000
    action: Slack #data-quality channel

  P2_TenantDataSkew:
    query: |
      SELECT tenant_id, COUNT(*) as event_count,
             COUNT(*) / AVG(COUNT(*)) OVER() as ratio
      FROM silver.user_events
      WHERE dt = CURRENT_DATE
      GROUP BY tenant_id
      HAVING ratio > 10
    threshold: ratio > 10
    action: Investigate potential DDoS or data quality issue

Key Metrics Dashboard:
  - Data freshness by source (target: <1 min streaming, <2 hours batch)
  - Pipeline success rate (target: >99.5%)
  - DQ check pass rate (target: >99%)
  - Storage cost per TB (target: <$25/TB/month)
  - Query performance P95 (target: <5 seconds)
  - Tenant data access audit (weekly review)

Recovery Procedures:
  CDC_Lag_Recovery:
    1. Check DMS task status in console
    2. Identify bottleneck (source load, network, target write)
    3. Scale up replication instance if needed
    4. Consider parallel tasks for large tables

  Corrupt_Partition:
    1. Identify affected partition via DQ checks
    2. Move corrupt data to quarantine
    3. Reprocess from Bronze layer
    4. Run MSCK REPAIR TABLE
    5. Validate row counts match
```

### Trade-offs Summary

- **Lambda architecture complexity** for accuracy + speed (alternative: simpler Kappa)
- **Delta Lake over Iceberg** for better Spark integration (trade: vendor lock-in)
- **Redshift + Athena** dual engine for flexibility (trade: higher cost)
- **Managed services (MWAA, MSK)** over self-hosted (trade: less control, vendor lock-in)
- **Pre-aggregation** for performance (trade: storage cost, limited ad-hoc)
- **Synchronous DQ checks** for data quality (trade: added latency)
- **Multi-region** for compliance/DR (trade: complexity, eventual consistency)

### Risks & Mitigations

1. **Risk**: Tenant data leakage across boundaries
   - **Mitigation**: Row-level security + automated testing + audit logs + penetration testing

2. **Risk**: GDPR non-compliance with 30-day deletion
   - **Mitigation**: Crypto-shredding + automated deletion workflows + compliance dashboard

3. **Risk**: Costs exceeding $0.50/user/month target
   - **Mitigation**: Aggressive tiering + spot instances + usage quotas + cost anomaly detection

4. **Risk**: Schema evolution breaking downstream consumers
   - **Mitigation**: Schema registry + backward compatibility enforcement + canary deployments

5. **Risk**: Real-time pipeline failure causing data loss
   - **Mitigation**: Kafka retention 7 days + S3 backup + exactly-once semantics + replay capability

## Customer Data Access Solution

### Secure External Sharing Architecture

**Option 1: API-Based Access (Recommended)**
```
[Customer Request] → [API Gateway] → [Auth Service] → [Rate Limiter]
                                           ↓
                                    [Tenant Context]
                                           ↓
                            [Redshift Data Sharing / Athena Federation]
                                           ↓
                                    [Result Cache]
                                           ↓
                                    [Customer Response]
```

**Implementation:**
- **Authentication**: OAuth 2.0 + JWT with tenant claims
- **Authorization**: Attribute-based access control (ABAC)
- **Rate Limiting**: 1000 requests/hour per tenant
- **Data Filtering**: Automatic tenant_id injection in all queries
- **Audit**: Every access logged to CloudTrail + Splunk

**Option 2: Managed Export**
- Scheduled exports to customer S3 buckets
- Cross-account IAM roles with external ID
- Encryption with customer-managed KMS keys
- Signed URLs with 24-hour expiration

**Option 3: BI Embedding**
- Embedded QuickSight dashboards
- Row-level security via tenant_id
- Custom domains for white-labeling
- Usage-based pricing model

### Security Controls

```python
# Tenant isolation middleware
class TenantIsolation:
    def apply_filter(self, query, tenant_id):
        return f"""
        WITH tenant_data AS (
            SELECT * FROM ({query}) base
            WHERE tenant_id = {tenant_id}
            AND NOT EXISTS (
                SELECT 1 FROM compliance.deletion_requests
                WHERE user_id = base.user_id
            )
        )
        SELECT * FROM tenant_data
        """

    def validate_access(self, tenant_id, user_claims):
        # Verify tenant membership
        # Check data residency requirements
        # Apply rate limits
        # Log access attempt
        pass
```

This architecture provides Atlassian with a scalable, secure, and cost-effective unified analytics platform that handles both real-time and batch workloads while maintaining strict tenant isolation and compliance requirements.