# Metrics Alerting System - Data Architecture Design

## 1) Assumptions & Constraints

**Explicit Assumptions:**
- Volume: 100M+ events/day, 5K events/second peak
- Data freshness: Near real-time (<5 min) for critical metrics, hourly for aggregations
- Retention: 7 days hot, 90 days warm, 3 years cold storage
- Cloud environment: AWS-native deployment preferred
- Budget: Optimize for cost-performance balance
- Compliance: GDPR-compliant with PII handling

**Unknowns:**
- Exact metric cardinality (assumed 1000+ unique metric types)
- Peak seasonality patterns (assumed 3x normal traffic)

## 2) Requirements

**Functional Requirements:**
- Real-time metric ingestion from multiple sources (applications, infrastructure, third-party)
- Automated anomaly detection with configurable thresholds
- Multi-dimensional drill-down capability for root cause analysis
- Self-service analytics for business users
- API access for programmatic metric retrieval

**Non-Functional Requirements:**
- Query latency: P99 < 3 seconds for analytical queries
- Data freshness SLA: 5 minutes for streaming, 1 hour for batch
- Availability: 99.95% uptime for serving layer
- Scalability: Linear scaling to 10x current volume
- Data accuracy: Exactly-once processing semantics where possible

## 3) High-Level Architecture

The system implements a Lambda architecture combining real-time streaming and batch processing pipelines. Events flow through Kafka/Kinesis into both a speed layer (Flink processing to serving store) and batch layer (hourly/daily Spark jobs to data warehouse). A unified serving layer provides consistent query interface across both paths, with pre-aggregated metrics for common access patterns and raw data retention for ad-hoc analysis.

```
[App Events | Infra Metrics | External APIs]
        |            |              |
    [Kafka/Kinesis Ingestion Hub]
        |                    |
   [Speed Layer]        [Batch Layer]
   (Flink Stream)       (Spark ETL)
        |                    |
   [Real-time Store]    [Data Warehouse]
   (DynamoDB/Redis)     (Redshift/Snowflake)
         \                  /
          \                /
        [Unified Serving API]
               |
    [Dashboards | Alerts | Analytics]
```

## 4) Ingestion Strategy (Batch vs Streaming; ETL vs ELT)

**Choice: Hybrid Streaming + Batch with ELT Pattern**

**Streaming Pipeline (Critical Metrics):**
- Apache Kafka for event streaming with schema registry
- Partition by metric_type for parallel processing
- Token bucket rate limiting at API gateway (10K req/sec per client)
- Backpressure handling via consumer lag monitoring
- Exactly-once semantics using Kafka transactions + idempotent producers

**Batch Pipeline (Historical/Complex Metrics):**
- Daily CDC from operational databases via Debezium
- Hourly file ingestion from S3 landing zones
- File compaction to target 256MB Parquet files
- Deduplication using event_id + timestamp composite key

**Why ELT:**
- Leverage warehouse compute for transformations
- Schema flexibility for evolving metrics
- Raw data preservation for reprocessing

## 5) Storage Design (Lake, Warehouse, Lakehouse)

**Architecture: Lakehouse + Specialized Stores**

**Data Tiers:**
```
Bronze (Raw) → Silver (Cleaned) → Gold (Business Metrics)
S3/Delta Lake → Delta Lake → Redshift + Materialized Views
```

**Schema Design:**
- Star schema for analytical workloads
- Fact tables: fact_events (granular), fact_metrics_hourly (aggregated)
- Dimension tables: dim_date, dim_metric_type, dim_source, dim_geography
- Slowly Changing Dimensions Type 2 for user/product attributes

**Table Formats:**
- Delta Lake for ACID transactions and time travel
- Schema evolution support for new metric types
- Z-order optimization on (date, metric_type) for query performance

**Partitioning Strategy:**
- Date-based partitioning (daily) for time-series queries
- Secondary clustering on metric_type for focused analysis
- Partition pruning via predicate pushdown

## 6) Processing & Orchestration

**Stream Processing (Apache Flink):**
- 5-minute tumbling windows for near real-time aggregations
- Watermark strategy: 10-second late arrival tolerance
- State management: RocksDB for large state, checkpointing every minute
- Exactly-once via two-phase commit with Kafka

**Batch Processing (Apache Spark):**
- Hourly incremental loads with MERGE operations
- Daily full aggregation refreshes
- Staging tables with atomic swap pattern for consistency

**Orchestration (Apache Airflow):**
- Event-driven triggers for streaming job monitoring
- Time-based schedules for batch aggregations
- SLA monitoring with automatic retries (3x with exponential backoff)
- Data quality gates between pipeline stages

## 7) Governance, Security, Quality

**Data Catalog & Lineage:**
- AWS Glue Catalog for metadata management
- Apache Atlas for end-to-end lineage tracking
- Business glossary for metric definitions
- Ownership mapping to teams/individuals

**Security:**
- IAM roles with least-privilege access
- KMS encryption at rest, TLS 1.3 in transit
- VPC endpoints for private connectivity
- Column-level masking for PII fields

**Data Quality Framework:**
- Schema validation at ingestion
- Completeness checks: null rates < 1%
- Uniqueness validation on composite keys
- Volume drift detection: ±20% threshold
- Distribution validation for metric values
- DLQ for failed records with manual replay capability

**Compliance:**
- GDPR: 30-day deletion workflows
- Audit logging for all data access
- PII tokenization with vault storage

## 8) Scalability, Performance & Cost

**Horizontal Scaling:**
- Kafka: 100 partitions, 3x replication
- Flink: Auto-scaling based on lag (10-100 workers)
- Warehouse: Auto-scaling clusters (4-32 nodes)

**Performance Optimization:**
- Partition pruning reduces scan by 95%
- Columnar compression (Snappy): 10:1 ratio
- Materialized views for top 20 query patterns
- Result caching with 1-hour TTL
- Bloom filters for high-cardinality joins

**Cost Optimization:**
- S3 Intelligent Tiering for automatic archival
- Reserved capacity for predictable workloads (40% discount)
- Spot instances for batch processing (70% cost reduction)
- Query result caching reduces compute by 60%
- Data lifecycle: Hot (7d) → Warm (90d) → Cold (3y) → Archive

## 9) Design Trade-offs & Principles

**Trade-offs Made:**
- **Latency vs Cost**: Chose 5-min windows over real-time to reduce infrastructure costs by 60%
- **Consistency vs Availability**: Eventually consistent for metrics, prioritizing availability (AP in CAP)
- **Flexibility vs Performance**: Star schema over denormalized wide tables for query flexibility
- **Managed vs Self-Hosted**: AWS managed services to reduce operational overhead despite vendor lock-in
- **Accuracy vs Speed**: Approximate algorithms (HyperLogLog) for unique counts in streaming layer

**Core Principles:**
- Idempotent operations for reliability
- Immutable event log as source of truth
- Separation of compute and storage
- Schema-on-read for flexibility
- Graceful degradation over hard failures

## 10) Fault Tolerance & Ops Runbook

| Failure | Protection | Operator Action |
| --- | --- | --- |
| Kafka broker down | RF=3, min.insync=2, ISR monitoring | None; automatic failover |
| API rate limit hit | Circuit breaker + exponential backoff | Monitor; scale if persistent |
| Flink job crash | Checkpoint recovery + restart policy | Verify checkpoints; restart from last |
| Bad schema in stream | Schema registry validation | Reject messages; alert dev team |
| Warehouse query timeout | Query timeout 300s + queue mgmt | Kill long queries; optimize SQL |
| Data quality failure | Validation gates + DLQ | Investigate DLQ; fix & replay |
| Storage quota exceeded | 80% threshold alerts | Trigger archival; expand quota |
| Network partition | Multi-AZ deployment | None; automatic rerouting |

## 11) Back-of-Envelope Estimations

**Throughput Requirements:**
```
Peak: 5,000 events/sec
Daily: 100M events × 1KB/event = 100GB/day raw
Yearly: 36TB raw → 3.6TB compressed (10:1 ratio)
```

**Kafka Sizing:**
```
Partitions: 100 (50 events/sec/partition)
Retention: 7 days × 100GB/day = 700GB
Replication: 700GB × 3 = 2.1TB total
```

**Warehouse Sizing:**
```
Hot tier: 7 days × 10GB/day (aggregated) = 70GB
Warm tier: 90 days × 10GB/day = 900GB
Query concurrency: 50 concurrent users
Nodes needed: 4 × dc2.large (900GB / 256GB per node)
```

## 12) Service Mappings

**AWS Stack:**
- Ingestion: Kinesis Data Streams, MSK (Kafka)
- Processing: Kinesis Analytics (Flink), EMR (Spark), Lambda
- Storage: S3 + Delta Lake, Redshift, DynamoDB
- Orchestration: Step Functions, MWAA (Airflow)
- Catalog: Glue Catalog, Lake Formation
- Monitoring: CloudWatch, X-Ray
- Analytics: Athena, QuickSight

**GCP Stack:**
- Ingestion: Pub/Sub, Dataflow
- Processing: Dataproc, Cloud Run
- Storage: GCS, BigQuery
- Orchestration: Cloud Composer
- Catalog: Data Catalog, Dataplex

**Technology Agnostic:**
- Apache Kafka, Flink, Spark, Airflow
- Delta Lake, Iceberg
- Prometheus, Grafana
- Great Expectations, dbt

## 13) Deliverables

### Architecture Summary
A Lambda architecture metrics system combining real-time streaming (Kafka→Flink→DynamoDB) and batch processing (S3→Spark→Redshift) paths. The system ingests 100M+ events daily, provides 5-minute metric freshness for critical KPIs, supports multi-dimensional analysis through a star schema design, and maintains 3-year retention with intelligent tiering. Cost-optimized through reserved capacity, spot instances, and automated archival while maintaining 99.95% availability.

### ASCII Diagram
```
┌─────────────────────────────────────┐
│         Event Sources               │
│  [Apps] [Infra] [External APIs]     │
└─────────┬───────────┬───────────────┘
          │           │
    ┌─────▼─────┐ ┌───▼────┐
    │  Kinesis  │ │  S3     │
    │  Streams  │ │ Landing │
    └─────┬─────┘ └────┬────┘
          │            │
    ┌─────▼─────┐     │
    │   Flink   │     │
    │  Streaming│     │
    └─────┬─────┘     │
          │           │
    ┌─────▼─────┐ ┌───▼────┐
    │ DynamoDB  │ │  EMR    │
    │ Real-time │ │  Spark  │
    └─────┬─────┘ └────┬────┘
          │            │
          └─────┬──────┘
                │
          ┌─────▼─────┐
          │ Redshift  │
          │    DW     │
          └─────┬─────┘
                │
          ┌─────▼─────┐
          │   API     │
          │  Gateway  │
          └─────┬─────┘
                │
    ┌───────────▼───────────┐
    │ [Dashboard] [Alerts]  │
    └───────────────────────┘
```

### Table Schema (Fact)
```sql
CREATE TABLE fact_metrics_hourly (
    metric_hour TIMESTAMP,
    metric_id VARCHAR(100),
    metric_type_id INT,
    source_id INT,
    metric_value DECIMAL(18,4),
    event_count BIGINT,
    unique_entities INT,
    percentile_95 DECIMAL(18,4),
    anomaly_score DECIMAL(5,2),
    PRIMARY KEY (metric_hour, metric_id)
) PARTITION BY RANGE (metric_hour);
```

### Partitioning Plan
- Primary: Daily partitions on metric_hour
- Clustering: metric_type_id for query optimization
- Retention: Automatic partition drop after 90 days
- Compaction: Daily OPTIMIZE on previous day's partitions

### DQ Checklist
- [ ] Schema validation at ingestion
- [ ] Null rate < 1% for required fields
- [ ] Event timestamp within [-1 hour, now]
- [ ] Metric values within expected ranges
- [ ] No duplicate (event_id, timestamp) pairs
- [ ] Daily volume within ±20% of baseline
- [ ] Data freshness < SLA thresholds

### Runbook Snippet
```yaml
alerts:
  - name: high_ingestion_lag
    query: SELECT MAX(lag_seconds) FROM consumer_lag
    threshold: 300
    action: Scale Kafka consumers; check for poison messages

  - name: data_quality_failure
    query: SELECT COUNT(*) FROM dq_failures WHERE date = CURRENT_DATE
    threshold: 1000
    action: Check DLQ; notify data engineering team

  - name: query_performance_degradation
    query: SELECT AVG(query_time_ms) FROM query_logs WHERE time > NOW() - INTERVAL '5m'
    threshold: 3000
    action: Check for missing statistics; run ANALYZE; review slow query log
```

### Trade-offs
- Chose eventual consistency over strong consistency for better availability and cost
- Selected 5-minute windows over true real-time to reduce infrastructure costs by 60%
- Implemented star schema over wide tables for flexibility despite join overhead
- Used managed services over self-hosted for reduced operational burden
- Applied sampling for high-cardinality metrics to control storage costs

### Top 5 Risks & Mitigations
1. **Schema Evolution Breaks Consumers** → Enforce backward compatibility in schema registry
2. **Cascade Failures During Peak** → Circuit breakers + bulkhead pattern + graceful degradation
3. **Data Quality Issues Go Undetected** → Automated DQ checks at each pipeline stage + monitoring
4. **Cost Overrun from Queries** → Query cost attribution + user quotas + result caching
5. **Compliance Violation (GDPR)** → Automated PII detection + retention policies + audit logs