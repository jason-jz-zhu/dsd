# Metrics Alerting Platform - Data System Architecture

## 1) Assumptions & Constraints

- **Volume**: 100M events/day, 5K metrics tracked, 1M active users
- **Latency**: Near real-time alerting (<5 min), interactive queries (<3 sec)
- **Cloud**: AWS-based deployment with multi-region support
- **Budget**: $50K/month for data infrastructure
- **Compliance**: GDPR/CCPA compliant with 3-year retention
- **Team**: 5 data engineers, 20 analysts as consumers
- **SLA**: 99.9% uptime for alerting, 99.5% for analytics
- **Peak Load**: 3x during business hours (9am-6pm PST)

## 2) Requirements

**Functional:**
- Ingest from 6+ heterogeneous sources (Kafka, APIs, S3, RDS)
- Calculate 5K+ business metrics with hourly/daily/weekly rollups
- Detect anomalies within 5 minutes of occurrence
- Enable drill-down analysis across 15+ dimensions
- Support cohort analysis and A/B test segmentation
- Provide self-service analytics for 20+ analysts

**Non-Functional:**
- P95 query latency <3 seconds for investigation queries
- 5-minute end-to-end latency for streaming metrics
- 3-year data retention with hot/warm/cold tiers
- Row-level security for customer data
- $50K/month cost ceiling
- Automated data quality checks on ingestion

## 3) High-Level Architecture

The platform follows a Lambda architecture pattern combining real-time streaming (speed layer) and batch processing (batch layer) converging in a dimensional data warehouse. **Ingestion** uses Kafka for streaming events and AWS DMS/Glue for batch sources. **Processing** employs Flink for stream processing and Spark for batch ETL. **Storage** implements a lakehouse architecture with S3/Delta Lake for raw data and Redshift for the serving layer. **Consumption** provides SQL access via Redshift, real-time dashboards via Grafana, and alerts via a custom anomaly detection service.

```
[Product Events]  [System Metrics]  [Business Data]  [External APIs]
       |                |                 |              |
   (Kafka 5K/s)    (CloudWatch)      (RDS/DMS)    (Webhooks+SQS)
        \               |                /              /
         \          [Kinesis]           /              /
          \            |               /              /
           +-----[Stream Layer]-------+              /
           |     (Flink/KDA)          |             /
           |          |               |            /
           v          v               v           v
    [S3 Raw Layer] -> [Delta Lake Bronze/Silver/Gold] -> [Redshift DW]
           |                    |                            |
    [Glue Catalog]      [Spark Batch ETL]            [dbt Transform]
                              |                              |
                        [Airflow DAG]                 [Anomaly Service]
                                                            |
                                                      [Alerts/Slack]
                                                            |
                                              [Grafana] [Tableau] [APIs]
```

## 4) Ingestion Strategy (Streaming + Batch ELT)

**Choice: Hybrid Streaming + Batch with ELT Pattern**
- **Streaming** (Kafka/Kinesis) for events requiring <5min latency
- **Batch** (DMS/Glue) for daily snapshots and reference data
- **Why ELT**: Leverage Redshift compute for transformations, schema flexibility

**Streaming Ingestion (Kafka → Kinesis Data Analytics):**
- **Partitioning**: By `event_type` and `timestamp_hour` (120 partitions)
- **Deduplication**: SHA256 hash on `(user_id, event_id, timestamp)`
- **Rate Limiting**: Token bucket at 10K events/sec with exponential backoff
- **Delivery**: Exactly-once semantics via Kafka transactions
- **Schema Registry**: Confluent Schema Registry with Avro

**Batch Ingestion (RDS → DMS → S3):**
- **CDC Strategy**: DMS with ongoing replication for dimension updates
- **File Format**: Parquet with snappy compression, 256MB target size
- **Landing**: `s3://data-lake/raw/{source}/{table}/year={}/month={}/day={}/`
- **Small Files**: Coalesce in Spark to 128-256MB files during bronze→silver

## 5) Storage Design (Lakehouse with Dimensional Warehouse)

**Architecture: Delta Lake (Bronze/Silver/Gold) + Redshift Star Schema**

**Lake Tiers:**
- **Bronze** (Raw): Immutable, partitioned by ingestion_date, 90-day retention
- **Silver** (Cleaned): Deduplicated, validated, partitioned by event_date
- **Gold** (Aggregated): Business metrics, pre-computed rollups

**Warehouse Star Schema:**
```sql
-- Core Fact Table
CREATE TABLE fact_events (
    event_key BIGINT ENCODE ZSTD,          -- Surrogate key
    event_id VARCHAR(64) ENCODE LZO,       -- Natural key for dedup
    timestamp_utc TIMESTAMP ENCODE AZ64,
    date_key INT ENCODE AZ64,              -- FK to dim_date
    hour_of_day SMALLINT ENCODE AZ64,
    user_key BIGINT ENCODE ZSTD,           -- FK to dim_user
    product_key INT ENCODE LZO,            -- FK to dim_product
    feature_key INT ENCODE LZO,            -- FK to dim_feature
    geo_key INT ENCODE LZO,                -- FK to dim_geography
    device_key INT ENCODE LZO,             -- FK to dim_device
    session_key BIGINT ENCODE ZSTD,        -- FK to dim_session
    experiment_key INT ENCODE LZO,         -- FK to dim_experiment
    event_type VARCHAR(50) ENCODE LZO,
    event_action VARCHAR(100) ENCODE LZO,
    metric_value DECIMAL(18,4) ENCODE AZ64,
    properties SUPER                        -- JSON for flexibility
) DISTSTYLE KEY DISTKEY(user_key)
SORTKEY(date_key, hour_of_day, product_key)
PARTITION BY RANGE(date_key);

-- Aggregated Metrics Fact
CREATE TABLE fact_metrics_hourly (
    metric_hour TIMESTAMP ENCODE AZ64,
    metric_name VARCHAR(100) ENCODE LZO,
    product_key INT ENCODE LZO,
    user_segment_key INT ENCODE LZO,
    geo_key INT ENCODE LZO,
    metric_value DECIMAL(18,4) ENCODE AZ64,
    metric_count BIGINT ENCODE AZ64,
    comparison_wow_pct DECIMAL(5,2),
    comparison_mom_pct DECIMAL(5,2),
    is_anomaly BOOLEAN,
    anomaly_score DECIMAL(5,2)
) DISTSTYLE EVEN
SORTKEY(metric_hour, metric_name, product_key);
```

**Partitioning Strategy:**
- **Events**: By `date_key` (daily) + clustering on `product_key`
- **Metrics**: By `metric_hour` (hourly) for fast time-series queries
- **Users**: No partitioning, distribute on `user_key` for join performance

## 6) Processing & Orchestration

**Stream Processing (Flink on Kinesis Analytics):**
```python
# Windowing for real-time metrics
TumblingWindow(5_minutes)
SlidingWindow(1_hour, slide=5_minutes)

# Watermarks for late data
watermark = current_eventtime - 10_minutes

# State management
StateTTL = 24_hours for user sessions
CheckpointInterval = 1_minute
```

**Batch Processing (Spark on EMR):**
- **Schedule**: Hourly for silver layer, daily for gold aggregations
- **Merge Strategy**: Delta MERGE for upserts, maintaining SCD Type 2 for dimensions
```sql
MERGE INTO silver.events AS target
USING staging.events AS source
ON target.event_id = source.event_id
WHEN MATCHED AND source.updated_at > target.updated_at THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;
```

**Orchestration (Airflow):**
```python
# DAG Dependencies
raw_ingestion >> validate_schema >> deduplicate >>
compute_metrics >> detect_anomalies >> update_warehouse >>
send_alerts >> update_dashboards
```

## 7) Governance, Security, Quality

**Data Catalog & Lineage:**
- AWS Glue Catalog for schema management
- DataHub for end-to-end lineage tracking
- Business glossary in Confluence

**Security:**
- IAM roles with least privilege per service
- KMS encryption for S3 (AES-256) and Redshift
- VPC endpoints for private connectivity
- Column-level encryption for PII fields

**Data Quality Framework:**
```python
quality_checks = {
    "schema": ["column_count", "data_types", "required_fields"],
    "completeness": ["null_rate < 5%", "unique_keys"],
    "validity": ["metric_value >= 0", "timestamp < now()"],
    "consistency": ["user_count_variance < 10%"],
    "volume": ["daily_events between 80M and 120M"]
}
# Failed records → DLQ (s3://data-lake/dlq/) for manual review
```

**Compliance:**
- GDPR: User deletion via CASCADE DELETE with 30-day grace
- Audit logs to CloudTrail
- PII tokenization using SHA256 with salt

## 8) Scalability, Performance & Cost

**Scalability:**
- Kafka: 120 partitions, auto-scaling 5-20 brokers
- Flink: 10-50 task managers based on backpressure
- EMR: Spot instances with 20-100 r5.xlarge nodes
- Redshift: RA3.4xlarge (4-16 nodes) with concurrency scaling

**Performance Optimization:**
- Redshift: Automatic Table Optimization (ATO) + VACUUM weekly
- File sizes: Target 128MB Parquet files with Zstandard compression
- Materialized views for top 20 query patterns
- Result cache with 24-hour TTL

**Cost Optimization:**
| Component | Strategy | Monthly Cost |
|-----------|----------|-------------|
| Storage (S3) | Lifecycle: Standard→IA after 30d→Glacier after 90d | $3,000 |
| Compute (EMR) | 70% Spot instances, auto-terminate after 1hr idle | $8,000 |
| Warehouse (Redshift) | Reserved Instances + pause dev cluster nights | $15,000 |
| Streaming (Kafka/Kinesis) | On-demand scaling based on throughput | $5,000 |
| Network | VPC endpoints to avoid data transfer | $2,000 |
| **Total** | | **$33,000** |

## 9) Design Trade-offs & Principles

- **Lambda vs Kappa**: Lambda chosen for reprocessing capability despite complexity
- **Redshift vs BigQuery**: Redshift for better Tableau integration, despite BigQuery's superior streaming
- **Exactness vs Speed**: Accept 1% duplicate risk for <5min latency
- **Normalization vs Performance**: Denormalized fact table with SUPER columns for flexibility
- **Managed vs Self-hosted**: Managed services (Kinesis, Glue) for reduced ops burden
- **Cost vs Latency**: Batch hourly aggregations vs real-time for 80% cost savings

## 10) Fault Tolerance & Ops Runbook

| Failure | Protection | Operator Action |
|---------|------------|-----------------|
| Kafka broker down | RF=3, ISR=2, rack awareness | None; auto-rebalance |
| API rate limit | Circuit breaker + exponential backoff | Monitor; adjust rate limiter |
| Schema change | Schema evolution + compatibility check | Review PR; deploy backward-compatible |
| Flink job crash | Checkpointing + auto-restart (3 attempts) | Check logs; manual intervention if persists |
| Data quality fail | Quarantine to DLQ + alert | Investigate root cause; backfill if needed |
| Redshift query timeout | WLM queues + query monitoring rules | Kill long queries; optimize SQL |
| Late arriving data | 24hr watermark + daily reconciliation | Run catchup job via Airflow |
| Anomaly false positive | Statistical thresholds + manual override | Tune sensitivity; add to exclusion list |
| S3 outage | Multi-region replication | Failover to secondary region |
| Cost spike | Budget alerts + auto-scaling limits | Review usage; optimize queries |

## 11) Back-of-Envelope Estimations

**Data Volume:**
- Events: 100M/day × 1KB = 100GB/day raw
- Compressed Parquet: 100GB × 0.2 = 20GB/day
- 3-year retention: 20GB × 365 × 3 = 22TB in S3
- Hot data (30 days): 20GB × 30 = 600GB in Redshift

**Throughput:**
- Peak: 100M/day × 3 (peak) / 86400s = 3,500 events/sec
- Kafka partitions needed: 3,500/100 (per partition) = 35 (use 120 for growth)
- Flink parallelism: 3,500/500 (per task) = 7 (use 10 for headroom)

**Query Performance:**
- Fact table rows: 100M × 30 days = 3B rows
- With proper SORTKEY: 3B/128 (nodes) = 23M rows scanned
- At 100MB/s scan: 23M × 1KB / 100MB = 0.23 seconds

**Cost Breakdown:**
- Storage: 22TB × $0.023/GB = $506/month
- Compute hours: 24 × 30 × 10 instances × $0.50 = $3,600/month
- Data transfer: 1TB/day × $0.09/GB × 30 = $2,700/month

## 12) Service Mappings

**AWS Stack (Primary):**
- **Ingestion**: Kinesis Data Streams, DMS, API Gateway, SQS
- **Processing**: Kinesis Analytics (Flink), EMR (Spark), Glue ETL, Lambda
- **Storage**: S3, Delta Lake on S3, Redshift, DynamoDB (metadata)
- **Orchestration**: Step Functions, Airflow on EKS, EventBridge
- **Analytics**: Athena, QuickSight, SageMaker (anomaly detection)
- **Monitoring**: CloudWatch, X-Ray, CloudTrail
- **Governance**: Lake Formation, Glue Catalog, AWS Config

**Alternative GCP Stack:**
- Pub/Sub → Dataflow → BigQuery → Looker
- Cloud Composer, Dataproc, Cloud DLP

**OSS Components:**
- Apache Kafka, Apache Flink, Apache Spark
- Delta Lake/Apache Iceberg, dbt, Great Expectations
- Grafana, Superset, DataHub

## 13) Deliverables

### A. Architecture Summary (150 words)

The Metrics Alerting Platform implements a Lambda architecture combining real-time streaming via Kafka/Flink with batch processing through Spark/Airflow, converging in a Redshift dimensional warehouse optimized for root cause analysis. Events flow through a three-tier lakehouse (Bronze/Silver/Gold in Delta Lake) before loading into star schema fact and dimension tables. The system processes 100M daily events with <5-minute streaming latency and <3-second query response times.

Key innovations include hybrid ingestion supporting both CDC and event streams, automatic anomaly detection using statistical models, and pre-computed metric rollups for common investigation patterns. The dimensional model enables rapid drill-down across 15+ dimensions including user segments, products, experiments, and geography. Data quality gates ensure reliability while column-level security maintains compliance. The architecture scales horizontally at each layer and operates within a $33K/month budget through intelligent use of spot instances, data lifecycle policies, and caching strategies.

### B. Core Tables DDL

```sql
-- Date Dimension (SCD Type 0)
CREATE TABLE dim_date (
    date_key INT PRIMARY KEY,
    date_actual DATE,
    epoch BIGINT,
    day_name VARCHAR(10),
    day_of_week INT,
    day_of_month INT,
    day_of_quarter INT,
    day_of_year INT,
    week_of_month INT,
    week_of_year INT,
    month_actual INT,
    month_name VARCHAR(10),
    quarter_actual INT,
    year_actual INT,
    is_weekend BOOLEAN,
    is_holiday BOOLEAN,
    holiday_name VARCHAR(50),
    is_peak_season BOOLEAN
) DISTSTYLE ALL;

-- User Dimension (SCD Type 2)
CREATE TABLE dim_user (
    user_key BIGINT PRIMARY KEY,
    user_id VARCHAR(64),
    user_created_date DATE,
    subscription_tier VARCHAR(20),
    user_segment VARCHAR(50),
    cohort_month VARCHAR(7),
    lifecycle_stage VARCHAR(20),
    is_churned BOOLEAN,
    churn_date DATE,
    total_tasks_created INT,
    total_sessions INT,
    valid_from TIMESTAMP,
    valid_to TIMESTAMP,
    is_current BOOLEAN
) DISTSTYLE KEY DISTKEY(user_key)
SORTKEY(user_id, valid_from);

-- Product/Feature Dimension
CREATE TABLE dim_product (
    product_key INT PRIMARY KEY,
    product_name VARCHAR(50),
    product_category VARCHAR(50),
    feature_name VARCHAR(100),
    feature_category VARCHAR(50),
    ui_component VARCHAR(100),
    release_date DATE,
    deprecation_date DATE,
    is_active BOOLEAN,
    is_experiment BOOLEAN
) DISTSTYLE ALL;

-- Geography Dimension
CREATE TABLE dim_geography (
    geo_key INT PRIMARY KEY,
    country_code VARCHAR(2),
    country_name VARCHAR(100),
    region VARCHAR(50),
    subregion VARCHAR(50),
    timezone VARCHAR(50),
    currency_code VARCHAR(3),
    language_code VARCHAR(5)
) DISTSTYLE ALL;

-- Device Dimension
CREATE TABLE dim_device (
    device_key INT PRIMARY KEY,
    device_type VARCHAR(20),
    os_name VARCHAR(50),
    os_version VARCHAR(20),
    browser_name VARCHAR(50),
    browser_version VARCHAR(20),
    is_mobile BOOLEAN,
    screen_resolution VARCHAR(20)
) DISTSTYLE ALL;

-- Experiment Dimension
CREATE TABLE dim_experiment (
    experiment_key INT PRIMARY KEY,
    experiment_id VARCHAR(64),
    experiment_name VARCHAR(200),
    variant_name VARCHAR(50),
    start_date DATE,
    end_date DATE,
    target_metric VARCHAR(100),
    is_active BOOLEAN,
    experiment_status VARCHAR(20)
) DISTSTYLE ALL;
```

### C. Investigation Query Templates

```sql
-- Root Cause Analysis for "Task Creation -15% WoW"
WITH metric_breakdown AS (
    SELECT
        d.week_of_year,
        d.year_actual,
        p.product_name,
        p.feature_name,
        u.subscription_tier,
        u.lifecycle_stage,
        g.country_name,
        g.region,
        dv.device_type,
        dv.os_name,
        e.experiment_name,
        e.variant_name,
        COUNT(DISTINCT f.user_key) as unique_users,
        COUNT(*) as task_creations,
        COUNT(*) * 1.0 / NULLIF(COUNT(DISTINCT f.user_key), 0) as tasks_per_user
    FROM fact_events f
    JOIN dim_date d ON f.date_key = d.date_key
    JOIN dim_user u ON f.user_key = u.user_key
    JOIN dim_product p ON f.product_key = p.product_key
    JOIN dim_geography g ON f.geo_key = g.geo_key
    JOIN dim_device dv ON f.device_key = dv.device_key
    LEFT JOIN dim_experiment e ON f.experiment_key = e.experiment_key
    WHERE f.event_type = 'task_creation'
        AND d.date_actual >= CURRENT_DATE - INTERVAL '14 days'
    GROUP BY 1,2,3,4,5,6,7,8,9,10,11,12
),
week_over_week AS (
    SELECT
        *,
        LAG(task_creations, 1) OVER (
            PARTITION BY product_name, feature_name, subscription_tier,
                        country_name, device_type, experiment_name
            ORDER BY year_actual, week_of_year
        ) as prev_week_tasks,
        (task_creations - LAG(task_creations, 1) OVER (
            PARTITION BY product_name, feature_name, subscription_tier,
                        country_name, device_type, experiment_name
            ORDER BY year_actual, week_of_year
        )) * 100.0 / NULLIF(LAG(task_creations, 1) OVER (
            PARTITION BY product_name, feature_name, subscription_tier,
                        country_name, device_type, experiment_name
            ORDER BY year_actual, week_of_year
        ), 0) as wow_change_pct
    FROM metric_breakdown
)
SELECT
    product_name,
    feature_name,
    subscription_tier,
    lifecycle_stage,
    country_name,
    device_type,
    experiment_name || ' - ' || variant_name as experiment_variant,
    task_creations as current_week_tasks,
    prev_week_tasks,
    wow_change_pct,
    unique_users,
    tasks_per_user,
    -- Impact contribution
    (task_creations - prev_week_tasks) * 100.0 /
        SUM(ABS(task_creations - prev_week_tasks)) OVER () as impact_contribution_pct
FROM week_over_week
WHERE week_of_year = EXTRACT(week FROM CURRENT_DATE)
    AND ABS(wow_change_pct) > 5  -- Focus on significant changes
ORDER BY ABS(impact_contribution_pct) DESC
LIMIT 20;

-- Anomaly Detection Pattern
WITH hourly_metrics AS (
    SELECT
        DATE_TRUNC('hour', timestamp_utc) as metric_hour,
        COUNT(*) as hourly_tasks,
        COUNT(DISTINCT user_key) as hourly_users
    FROM fact_events
    WHERE event_type = 'task_creation'
        AND timestamp_utc >= CURRENT_TIMESTAMP - INTERVAL '7 days'
    GROUP BY 1
),
statistics AS (
    SELECT
        metric_hour,
        hourly_tasks,
        AVG(hourly_tasks) OVER (
            ORDER BY metric_hour
            ROWS BETWEEN 168 PRECEDING AND 1 PRECEDING
        ) as rolling_avg,
        STDDEV(hourly_tasks) OVER (
            ORDER BY metric_hour
            ROWS BETWEEN 168 PRECEDING AND 1 PRECEDING
        ) as rolling_stddev
    FROM hourly_metrics
)
SELECT
    metric_hour,
    hourly_tasks,
    rolling_avg,
    rolling_stddev,
    (hourly_tasks - rolling_avg) / NULLIF(rolling_stddev, 0) as z_score,
    CASE
        WHEN ABS((hourly_tasks - rolling_avg) / NULLIF(rolling_stddev, 0)) > 3
        THEN 'ANOMALY'
        ELSE 'NORMAL'
    END as status
FROM statistics
WHERE metric_hour >= CURRENT_TIMESTAMP - INTERVAL '24 hours'
ORDER BY metric_hour DESC;
```

### D. Partitioning & Clustering Plan

| Table | Partition Key | Sort/Cluster Keys | Rationale |
|-------|--------------|-------------------|-----------|
| fact_events | date_key (daily) | timestamp_utc, product_key, user_key | Time-series queries, product analysis |
| fact_metrics_hourly | metric_hour (monthly) | metric_name, product_key | Metric trending, alerting queries |
| dim_user | None | user_id, valid_from | SCD2 lookups, user journey |
| audit_log | year, month | timestamp, user_id | Compliance queries |

### E. Data Quality Checklist

```yaml
ingestion_checks:
  - name: schema_validation
    query: "SELECT COUNT(*) FROM information_schema.columns WHERE table_name = ?"
    threshold: "column_count >= expected_columns"

  - name: primary_key_uniqueness
    query: "SELECT COUNT(*) - COUNT(DISTINCT event_id) FROM staging.events"
    threshold: "duplicate_count = 0"

  - name: timestamp_validity
    query: "SELECT COUNT(*) FROM staging.events WHERE timestamp_utc > NOW()"
    threshold: "future_events = 0"

post_load_checks:
  - name: volume_drift
    query: |
      SELECT ABS(1 - (
        SELECT COUNT(*) FROM fact_events WHERE date_key = ?
      ) / (
        SELECT AVG(daily_count) FROM (
          SELECT COUNT(*) as daily_count
          FROM fact_events
          WHERE date_key BETWEEN ? - 7 AND ? - 1
          GROUP BY date_key
        )
      )) as drift_pct
    threshold: "drift_pct < 0.2"

  - name: metric_consistency
    query: |
      SELECT COUNT(*) FROM (
        SELECT user_key, SUM(metric_value) as total
        FROM fact_events
        WHERE event_type = 'task_creation'
        GROUP BY user_key
        HAVING total < 0
      )
    threshold: "invalid_metrics = 0"
```

### F. Monitoring & Alerting Configuration

```yaml
metrics:
  pipeline_health:
    - metric: ingestion_lag
      query: "SELECT MAX(CURRENT_TIMESTAMP - timestamp_utc) FROM fact_events"
      alert_threshold: "> 10 minutes"
      severity: HIGH

    - metric: error_rate
      source: CloudWatch
      namespace: AWS/Kinesis
      threshold: "> 1%"
      severity: MEDIUM

  business_metrics:
    - metric: task_creation_rate
      query: "SELECT COUNT(*) FROM fact_events WHERE event_type = 'task_creation' AND timestamp_utc > NOW() - INTERVAL '1 hour'"
      baseline: rolling_average_7d
      alert_threshold: "< baseline * 0.85 OR > baseline * 1.15"
      severity: HIGH

    - metric: unique_active_users
      query: "SELECT COUNT(DISTINCT user_key) FROM fact_events WHERE date_key = CURRENT_DATE"
      baseline: same_day_last_week
      alert_threshold: "< baseline * 0.90"
      severity: MEDIUM

alert_routing:
  HIGH: [pagerduty, slack_incidents, email_oncall]
  MEDIUM: [slack_alerts, email_team]
  LOW: [slack_monitoring]
```

### G. Trade-offs Summary

- **Real-time vs Batch**: 5-minute micro-batches balance latency and cost (80% savings vs true streaming)
- **Warehouse vs Lakehouse**: Redshift for analysts, Delta Lake for reprocessing flexibility
- **Normalization**: Star schema with denormalized facts for query performance
- **Deduplication**: Accept eventual consistency for speed, reconcile daily
- **Retention**: 3 tiers (hot/warm/cold) optimizing cost vs query performance

### H. Top 5 Risks & Mitigations

| Risk | Impact | Mitigation |
|------|--------|------------|
| Schema evolution breaks pipeline | HIGH | Implement schema registry with compatibility checks |
| Anomaly detection false positives | MEDIUM | ML model with feedback loop, manual override capability |
| Query performance degradation | HIGH | Materialized views, automatic table optimization, monitoring |
| Data quality issues go undetected | HIGH | Comprehensive DQ framework with circuit breakers |
| Cost overrun from data growth | MEDIUM | Automated lifecycle policies, query cost attribution |

## Implementation Roadmap

**Phase 1 (Weeks 1-4): Foundation**
- Set up Kafka/Kinesis ingestion for streaming events
- Implement Bronze layer in S3 with Glue Catalog
- Deploy basic Airflow DAGs for batch processing

**Phase 2 (Weeks 5-8): Core Pipeline**
- Build Flink streaming jobs for real-time metrics
- Implement Silver layer with deduplication and validation
- Create star schema in Redshift with initial dimensions

**Phase 3 (Weeks 9-12): Analytics & Alerting**
- Deploy anomaly detection service
- Build investigation query templates and dashboards
- Implement data quality monitoring framework

**Phase 4 (Weeks 13-16): Optimization**
- Add materialized views for common queries
- Implement cost optimization strategies
- Complete documentation and runbooks