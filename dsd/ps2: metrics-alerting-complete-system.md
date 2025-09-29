# Metrics Alerting System - Complete Architecture Design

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

---

## 1. System Requirements & Assumptions

### Functional Requirements
- **Multi-source ingestion**: Application events, infrastructure metrics, third-party APIs
- **Real-time alerting**: Automated anomaly detection with configurable thresholds
- **Root cause analysis**: Multi-dimensional drill-down capabilities
- **Self-service analytics**: Business user-friendly interfaces
- **API access**: Programmatic metric retrieval and integration

### Non-Functional Requirements
- **Scale**: 100M events/day baseline, 5K events/sec peak
- **Latency**: P99 < 3 seconds for analytical queries
- **Freshness**: 5 minutes for critical metrics, 1 hour for aggregations
- **Availability**: 99.95% uptime (4.38 hours downtime/year)
- **Retention**: 7 days hot, 90 days warm, 3 years cold

### Key Assumptions
- Cloud-native deployment (AWS/GCP)
- ~1000 unique metric types with moderate cardinality
- 3x traffic spikes during peak events
- GDPR compliance required for user data

---

## 2. High-Level Architecture

### System Overview
Lambda architecture combining speed and batch layers for optimal latency-cost tradeoffs:

```
┌─────────────────────────────────────────────────┐
│              Data Sources Layer                 │
│  [Applications] [Infrastructure] [External APIs]│
└────────────────┬────────────────────────────────┘
                 │
┌────────────────▼────────────────────────────────┐
│            Ingestion Layer                      │
│   [Kafka/Kinesis] ← Schema Registry → [S3/GCS]  │
└─────┬──────────────────────────────────┬────────┘
      │                                  │
┌─────▼──────┐                    ┌──────▼───────┐
│Speed Layer │                    │ Batch Layer  │
│  (Flink)   │                    │   (Spark)    │
└─────┬──────┘                    └──────┬───────┘
      │                                  │
┌─────▼──────┐                    ┌──────▼───────┐
│ Real-time  │                    │Data Warehouse│
│   Store    │                    │  (Redshift)  │
└─────┬──────┘                    └──────┬───────┘
      └─────────────┬────────────────────┘
                    │
           ┌────────▼────────┐
           │ Serving Layer   │
           │   (API + Cache) │
           └────────┬────────┘
                    │
        ┌───────────▼────────────┐
        │ Consumption Layer      │
        │[Dashboards] [Alerts]   │
        └────────────────────────┘
```

### Architecture Pattern Justification
- **Lambda over Kappa**: Reprocessing capability and cost optimization
- **ELT over ETL**: Schema flexibility and warehouse compute utilization
- **Lakehouse hybrid**: Best of both worlds - performance + flexibility

---

## 3. Comprehensive Data Model & Schema Design

### 3.1 Dimensional Model Overview (Star Schema)

```mermaid
erDiagram
    METRIC_EVENT ||--o{ ALERT : triggers
    METRIC_EVENT }|--|| METRIC_TYPE : categorized_by
    METRIC_EVENT }|--|| SOURCE_SYSTEM : generated_by
    METRIC_EVENT }o--|| USER : associated_with

    AGGREGATED_METRICS ||--|| METRIC_EVENT : derived_from
    ALERT ||--o{ INVESTIGATION : initiates
    ALERT }|--|| ALERT_RULE : based_on

    INVESTIGATION ||--o{ FINDING : produces
    INVESTIGATION }o--|| USER : assigned_to
```

### 3.2 Core Fact Tables

#### **fact_metric_events** - Raw Event Stream (100M+ events/day)

**Purpose**: Captures every single metric event at the most granular level.

**Data Sources**:
- Application events (clicks, API calls, transactions)
- Infrastructure metrics (CPU, memory, network)
- Business events (orders, signups, payments)
- Third-party webhooks and APIs

```sql
CREATE TABLE fact_metric_events (
    -- Keys
    event_key BIGINT IDENTITY(1,1) PRIMARY KEY,
    event_id VARCHAR(64) NOT NULL UNIQUE,

    -- Dimension Keys
    date_key INT NOT NULL,
    time_key INT NOT NULL,
    metric_type_key INT NOT NULL,
    source_system_key INT NOT NULL,
    user_key BIGINT,
    organization_key INT,
    geography_key INT,
    device_key INT,

    -- Degenerate Dimensions
    session_id VARCHAR(64),
    transaction_id VARCHAR(64),
    correlation_id VARCHAR(64),

    -- Metrics
    metric_value DECIMAL(38,10),
    metric_count BIGINT DEFAULT 1,
    duration_ms INT,

    -- Metadata
    event_timestamp TIMESTAMP NOT NULL,
    ingestion_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    properties JSONB,

    -- Quality
    data_quality_score DECIMAL(3,2),
    is_duplicate BOOLEAN DEFAULT FALSE,
    is_late_arrival BOOLEAN DEFAULT FALSE
) PARTITION BY RANGE (date_key);
```

**Data Flow**:
```
Applications → Kafka/Kinesis → Flink Validation → fact_metric_events
Databases → CDC/Debezium → Event Stream → fact_metric_events
APIs → Webhooks → API Gateway → fact_metric_events
```

#### **fact_metrics_aggregated** - Pre-computed Analytics

**Purpose**: Stores hourly/daily aggregations for fast querying without scanning billions of events.

**Data Generation**:
- Spark batch jobs (hourly)
- Flink stream processing (5-minute windows)
- Automatic rollups from fact_metric_events

```sql
CREATE TABLE fact_metrics_aggregated (
    -- Composite Key
    date_key INT NOT NULL,
    hour_key INT NOT NULL,
    metric_type_key INT NOT NULL,
    source_system_key INT NOT NULL,
    aggregation_level VARCHAR(20) NOT NULL, -- 'GLOBAL', 'ORG', 'USER'
    aggregation_key VARCHAR(64),

    -- Aggregated Metrics
    event_count BIGINT NOT NULL,
    unique_users INT,
    unique_sessions INT,

    -- Statistical Aggregates
    sum_value DECIMAL(38,10),
    avg_value DECIMAL(38,10),
    min_value DECIMAL(38,10),
    max_value DECIMAL(38,10),
    median_value DECIMAL(38,10),
    stddev_value DECIMAL(38,10),
    percentile_25 DECIMAL(38,10),
    percentile_75 DECIMAL(38,10),
    percentile_95 DECIMAL(38,10),
    percentile_99 DECIMAL(38,10),

    -- Time Comparisons (Pre-calculated)
    prev_hour_value DECIMAL(38,10),
    prev_day_value DECIMAL(38,10),
    prev_week_value DECIMAL(38,10),
    hour_over_hour_pct DECIMAL(5,2),
    day_over_day_pct DECIMAL(5,2),
    week_over_week_pct DECIMAL(5,2),

    -- Anomaly Detection
    baseline_value DECIMAL(38,10),
    expected_lower_bound DECIMAL(38,10),
    expected_upper_bound DECIMAL(38,10),
    z_score DECIMAL(5,2),
    is_anomaly BOOLEAN DEFAULT FALSE,
    anomaly_score DECIMAL(5,2),

    PRIMARY KEY (date_key, hour_key, metric_type_key, source_system_key,
                 aggregation_level, aggregation_key)
) PARTITION BY RANGE (date_key);
```

**Aggregation Pipeline**:
```
fact_metric_events → Spark Job (hourly) → Calculate Stats → fact_metrics_aggregated
                  ↓
            Flink (5-min) → Real-time Aggregates → fact_metrics_aggregated
```

#### **fact_alerts** - Alert Lifecycle Management

**Purpose**: Tracks every alert from creation through resolution.

**Data Sources**:
- Rule-based threshold breaches
- Statistical anomaly detection
- ML model predictions
- External monitoring tools

```sql
CREATE TABLE fact_alerts (
    -- Keys
    alert_key BIGINT IDENTITY(1,1) PRIMARY KEY,
    alert_id VARCHAR(64) NOT NULL UNIQUE,

    -- Dimension Keys
    date_key INT NOT NULL,
    time_key INT NOT NULL,
    metric_type_key INT NOT NULL,
    alert_rule_key INT NOT NULL,
    source_system_key INT NOT NULL,
    assigned_user_key BIGINT,

    -- Alert Details
    severity VARCHAR(20) NOT NULL, -- 'CRITICAL', 'HIGH', 'MEDIUM', 'LOW'
    status VARCHAR(20) NOT NULL, -- 'NEW', 'ACK', 'INVESTIGATING', 'RESOLVED'
    alert_type VARCHAR(50), -- 'THRESHOLD', 'ANOMALY', 'PATTERN'

    -- Metrics at Alert Time
    actual_value DECIMAL(38,10),
    expected_value DECIMAL(38,10),
    threshold_value DECIMAL(38,10),
    deviation_pct DECIMAL(10,2),

    -- Impact
    affected_users INT,
    affected_transactions INT,
    estimated_revenue_impact DECIMAL(15,2),

    -- Timeline
    triggered_at TIMESTAMP NOT NULL,
    acknowledged_at TIMESTAMP,
    resolved_at TIMESTAMP,

    -- Resolution
    resolution_type VARCHAR(50),
    root_cause_category VARCHAR(100),
    resolution_notes TEXT
);
```

**Alert Generation Logic**:
```sql
-- Example: Threshold-based alert
IF (SELECT avg_value FROM fact_metrics_aggregated
    WHERE metric_type = 'error_rate' AND hour = CURRENT_HOUR) > 0.05
THEN INSERT INTO fact_alerts (severity='HIGH', alert_type='THRESHOLD', ...)

-- Example: Anomaly-based alert
IF z_score > 3 OR anomaly_score > 0.95
THEN INSERT INTO fact_alerts (severity='CRITICAL', alert_type='ANOMALY', ...)
```

#### **fact_investigations** - Investigation Tracking

**Purpose**: Captures all activities performed during alert investigation.

**Data Sources**:
- Manual investigations by analysts
- Automated root cause analysis
- Tool interactions (queries, dashboards, correlations)

```sql
CREATE TABLE fact_investigations (
    -- Keys
    investigation_key BIGINT IDENTITY(1,1) PRIMARY KEY,
    investigation_id VARCHAR(64) NOT NULL,
    alert_key BIGINT NOT NULL,

    -- Investigation Details
    investigator_user_key BIGINT NOT NULL,
    investigation_type VARCHAR(50), -- 'MANUAL', 'AUTOMATED', 'HYBRID'

    -- Activities
    queries_executed INT,
    dashboards_viewed INT,
    segments_analyzed INT,
    correlations_checked INT,

    -- Findings
    root_cause_identified BOOLEAN,
    root_cause_category VARCHAR(100),
    root_cause_confidence DECIMAL(3,2),
    contributing_factors JSONB,

    -- Timeline
    started_at TIMESTAMP NOT NULL,
    completed_at TIMESTAMP,
    duration_minutes INT,

    -- Outcome
    action_taken VARCHAR(100),
    prevented_future_alerts BOOLEAN,

    FOREIGN KEY (alert_key) REFERENCES fact_alerts(alert_key)
);
```

### 3.3 How Fact Tables Work Together

```mermaid
flowchart LR
    subgraph "Data Flow Through Fact Tables"
        RAW[fact_metric_events<br/>100M events/day]
        AGG[fact_metrics_aggregated<br/>Hourly Rollups]
        ALERT[fact_alerts<br/>Alert Records]
        INVEST[fact_investigations<br/>Investigation Log]

        RAW -->|Aggregate| AGG
        AGG -->|Threshold Breach| ALERT
        RAW -->|Anomaly Detection| ALERT
        ALERT -->|Trigger| INVEST
        INVEST -->|Update| ALERT
    end
```

**Example Data Flow**:
1. **10:30:00**: 1000 API calls logged → `fact_metric_events`
2. **10:35:00**: 5-min aggregation shows error rate 8.5% → `fact_metrics_aggregated`
3. **10:35:30**: Alert triggered (threshold 5%) → `fact_alerts`
4. **10:36:00**: Investigation starts, queries executed → `fact_investigations`
5. **11:15:00**: Root cause found (bad deployment), resolution logged

### 3.4 Key Dimension Tables

```sql
-- Time dimension for analysis
CREATE TABLE dim_date (
    date_key INT PRIMARY KEY,
    date_actual DATE NOT NULL,
    day_name VARCHAR(10),
    month_name VARCHAR(10),
    quarter INT,
    year INT,
    is_weekend BOOLEAN,
    is_holiday BOOLEAN
);

-- Metric definitions
CREATE TABLE dim_metric_type (
    metric_type_key INT PRIMARY KEY,
    metric_name VARCHAR(200),
    metric_category VARCHAR(50), -- 'BUSINESS', 'TECHNICAL', 'INFRASTRUCTURE'
    unit_of_measure VARCHAR(50),
    aggregation_method VARCHAR(30), -- 'SUM', 'AVG', 'MAX', 'MIN'
    default_threshold DECIMAL(38,10),
    business_impact VARCHAR(20) -- 'CRITICAL', 'HIGH', 'MEDIUM', 'LOW'
);

-- User dimension with SCD Type 2
CREATE TABLE dim_user (
    user_key BIGINT PRIMARY KEY,
    user_id VARCHAR(64) NOT NULL,
    user_type VARCHAR(30), -- 'INTERNAL', 'EXTERNAL', 'SYSTEM'
    user_segment VARCHAR(50), -- 'POWER', 'REGULAR', 'CASUAL'
    organization_key INT,
    -- SCD Type 2 columns
    valid_from TIMESTAMP,
    valid_to TIMESTAMP,
    is_current BOOLEAN
);
```

### 3.5 Query Patterns for Cross-Table Analysis

```sql
-- Find what triggered an alert by joining aggregated metrics
SELECT
    a.alert_id,
    a.triggered_at,
    a.actual_value,
    agg.baseline_value,
    agg.z_score,
    mt.metric_name
FROM fact_alerts a
JOIN fact_metrics_aggregated agg
    ON a.metric_type_key = agg.metric_type_key
    AND a.date_key = agg.date_key
JOIN dim_metric_type mt ON a.metric_type_key = mt.metric_type_key
WHERE a.alert_id = 'ALERT-1234';

-- Track investigation efficiency across teams
SELECT
    u.user_segment,
    AVG(i.duration_minutes) as avg_investigation_time,
    AVG(i.queries_executed) as avg_queries,
    SUM(CASE WHEN i.root_cause_identified THEN 1 ELSE 0 END) * 100.0 / COUNT(*) as success_rate
FROM fact_investigations i
JOIN dim_user u ON i.investigator_user_key = u.user_key
JOIN fact_alerts a ON i.alert_key = a.alert_key
WHERE a.severity = 'CRITICAL'
GROUP BY u.user_segment;

-- Deep dive into raw events for specific alert window
SELECT
    e.event_timestamp,
    e.metric_value,
    e.session_id,
    u.user_segment,
    ss.system_name
FROM fact_metric_events e
JOIN fact_alerts a
    ON e.metric_type_key = a.metric_type_key
    AND e.date_key = a.date_key
JOIN dim_user u ON e.user_key = u.user_key
JOIN dim_source_system ss ON e.source_system_key = ss.source_system_key
WHERE a.alert_id = 'ALERT-1234'
    AND e.event_timestamp BETWEEN a.triggered_at - INTERVAL '1 hour'
                              AND a.triggered_at + INTERVAL '30 minutes'
ORDER BY e.event_timestamp;
```

### Design Patterns & Best Practices
- **Star schema**: Optimized for drill-down analysis
- **Pre-aggregation**: 100x query performance improvement
- **JSONB properties**: Schema flexibility without DDL
- **Partitioning**: Date-based for efficient data pruning
- **SCD Type 2**: Historical tracking of dimension changes
- **Fact constellation**: Multiple fact tables sharing dimensions
- **Degenerate dimensions**: Transaction IDs stored in fact tables

---

## 4. Data Pipeline Architecture

### 4.1 Data Flow Into Fact Tables

```mermaid
flowchart TB
    subgraph Sources["Data Sources"]
        APP[Application Events]
        INFRA[Infrastructure Metrics]
        BIZ[Business Transactions]
        EXT[External APIs]
    end

    subgraph Ingestion["Ingestion Layer"]
        KAFKA[Kafka/Kinesis Streams]
        CDC[CDC Pipeline]
        BATCH[S3 Batch Files]
    end

    subgraph Processing["Processing & Enrichment"]
        FLINK[Flink Stream<br/>5-min Windows]
        SPARK[Spark Batch<br/>Hourly Jobs]
        RULES[Alert Rules Engine]
    end

    subgraph FactTables["Fact Tables"]
        F1[fact_metric_events<br/>Raw Events]
        F2[fact_metrics_aggregated<br/>Rollups]
        F3[fact_alerts<br/>Alerts]
        F4[fact_investigations<br/>Investigations]
    end

    APP & INFRA & BIZ --> KAFKA
    EXT --> BATCH
    KAFKA --> FLINK --> F1
    BATCH --> SPARK --> F1
    F1 --> SPARK --> F2
    F1 --> FLINK --> F2
    F2 --> RULES --> F3
    F3 --> F4
```

### Ingestion Strategy

**Streaming Pipeline (Critical Metrics)**
- **Technology**: Apache Kafka with Schema Registry
- **Partitioning**: By metric_type (100 partitions)
- **Throughput**: 5K msg/sec with 3x replication
- **Guarantees**: Exactly-once with idempotent producers

**Batch Pipeline (Historical Data)**
- **Technology**: S3 → Spark ETL → Data Warehouse
- **Schedule**: Hourly incremental, daily full refresh
- **Format**: Parquet with Snappy compression
- **Optimization**: Compaction to 256MB files

### Processing Patterns

**Stream Processing (Apache Flink)**
```
Input → Deserialize → Validate → Window(5min) → Aggregate → Sink
         ↓ (failed)
      Dead Letter Queue
```

**Batch Processing (Apache Spark)**
```
S3 Raw → Read → Deduplicate → Transform → Optimize → Write
                      ↓
                Quality Checks → Alert
```

### Orchestration (Apache Airflow)
- Event-driven triggers for streaming monitoring
- Time-based schedules for batch jobs
- SLA tracking with automatic alerts
- 3x retry with exponential backoff

---

## 5. Storage Architecture

### Tiered Storage Strategy

| Tier | Duration | Storage | Access Pattern | Cost/GB |
|------|----------|---------|----------------|---------|
| Hot | 7 days | DynamoDB/Redis | Random, frequent | $0.25 |
| Warm | 90 days | Redshift | Analytical queries | $0.024 |
| Cold | 3 years | S3 Standard | Rare access | $0.023 |
| Archive | 7+ years | Glacier | Compliance only | $0.004 |

### Data Organization
- **Bronze Layer**: Raw events in S3 (immutable)
- **Silver Layer**: Cleaned, deduplicated in Delta Lake
- **Gold Layer**: Business metrics in Redshift

### Optimization Techniques
- Z-order clustering on (date, metric_type)
- Automatic vacuum and analyze
- Materialized views for top 20 query patterns
- Result caching with 1-hour TTL

---

## 6. Scalability & Performance

### Horizontal Scaling

**Auto-scaling Policies**
- Kafka: Scale brokers at 80% disk usage
- Flink: Scale workers based on consumer lag > 1000
- Redshift: Auto-scale 4-32 nodes based on queue depth

### Performance Optimizations
- **Partition pruning**: 95% reduction in data scanned
- **Columnar compression**: 10:1 compression ratio
- **Bloom filters**: For high-cardinality joins
- **Query result caching**: 60% compute reduction

### Capacity Planning

```
Daily Volume: 100M events × 1KB = 100GB raw
Compressed: 100GB / 10 = 10GB in warehouse
Monthly: 10GB × 30 = 300GB
Yearly: 3.6TB compressed storage

Kafka Sizing:
- Retention: 7 days × 100GB = 700GB
- With replication (3x): 2.1TB total
- Partitions: 100 (50 events/sec/partition)

Warehouse Nodes:
- Storage needed: 900GB (90 days warm)
- Nodes: 4 × dc2.large (256GB each)
- Concurrency: 50 queries
```

---

## 7. Data Quality & Governance

### Quality Framework

**Validation Layers**
1. **Schema**: JSON schema validation at ingestion
2. **Completeness**: Null rate < 1% threshold
3. **Uniqueness**: Duplicate detection on event_id
4. **Volume**: ±20% drift detection
5. **Distribution**: Statistical anomaly detection

**Quality Metrics Dashboard**
- Data freshness lag
- Schema violation rate
- Duplicate percentage
- Missing data gaps
- Volume anomalies

### Security & Compliance
- **Encryption**: AES-256 at rest, TLS 1.3 in transit
- **Access Control**: IAM roles with least privilege
- **Audit**: All data access logged to audit trail
- **PII Handling**: Tokenization with separate vault
- **GDPR**: 30-day deletion workflows

### Data Lineage
- End-to-end tracking with Apache Atlas
- Impact analysis for schema changes
- Data catalog with business glossary

---

## 8. Monitoring & Alerting

### Key Metrics to Monitor

| Component | Metric | Threshold | Action |
|-----------|--------|-----------|--------|
| Kafka | Consumer lag | > 10K messages | Scale consumers |
| Flink | Checkpoint duration | > 60 seconds | Investigate state size |
| Pipeline | End-to-end latency | > 10 minutes | Check for bottlenecks |
| Warehouse | Query queue | > 10 queries | Scale cluster |
| API | Response time P99 | > 3 seconds | Optimize query |
| Data Quality | Error rate | > 1% | Investigate root cause |

### Alerting Rules

```yaml
alerts:
  - name: high_ingestion_lag
    condition: kafka_lag > 10000
    severity: HIGH
    notification: pagerduty
    runbook: scale_consumers.md

  - name: data_freshness_breach
    condition: max(current_time - last_event) > 15min
    severity: CRITICAL
    notification: all_channels
    runbook: investigate_pipeline.md
```

---

## 9. Operational Excellence

### Fault Tolerance

| Failure Scenario | Protection Mechanism | Recovery Time |
|------------------|---------------------|---------------|
| Kafka broker failure | 3x replication, ISR=2 | < 1 minute |
| Flink job crash | Checkpoint recovery | < 5 minutes |
| Schema corruption | Schema registry validation | Immediate rejection |
| Warehouse overload | Query timeout + queueing | Graceful degradation |
| Network partition | Multi-AZ deployment | < 30 seconds |
| Data corruption | Immutable bronze layer | Full reprocessing |

### Disaster Recovery
- **RPO**: 5 minutes (last checkpoint)
- **RTO**: 30 minutes (full recovery)
- **Backup**: Daily snapshots to cross-region S3
- **Testing**: Quarterly DR drills

### Runbook Snippets

**High Lag Investigation**
1. Check consumer group status: `kafka-consumer-groups --describe`
2. Verify Flink job health: `flink list -r`
3. Check for data skew: `SELECT partition, COUNT(*) GROUP BY partition`
4. Scale if needed: `kubectl scale deployment flink-taskmanager --replicas=10`

---

## 10. Cost Optimization

### Strategies Implemented
- **Reserved Instances**: 40% discount on predictable workloads
- **Spot Instances**: 70% savings on batch processing
- **S3 Intelligent Tiering**: Automatic cost optimization
- **Query Result Caching**: 60% compute reduction
- **Data Lifecycle Management**: Automatic archival after 90 days

### Monthly Cost Breakdown (Estimated)
```
Streaming (Kafka/Kinesis): $3,000
Processing (Flink/Spark): $2,500
Storage (S3/Redshift): $1,500
Networking: $500
Total: ~$7,500/month for 100M events/day
```

---

## 11. Technology Stack

### AWS Implementation
- **Ingestion**: Kinesis Data Streams, MSK
- **Processing**: Kinesis Analytics, EMR
- **Storage**: S3, Redshift, DynamoDB
- **Orchestration**: Step Functions, MWAA
- **Monitoring**: CloudWatch, X-Ray

### GCP Implementation
- **Ingestion**: Pub/Sub, Dataflow
- **Processing**: Dataproc, Cloud Run
- **Storage**: GCS, BigQuery
- **Orchestration**: Cloud Composer
- **Monitoring**: Cloud Monitoring

### Open Source Stack
- **Ingestion**: Apache Kafka
- **Processing**: Apache Flink, Spark
- **Storage**: Delta Lake, PostgreSQL
- **Orchestration**: Apache Airflow
- **Monitoring**: Prometheus, Grafana

---

## 12. Implementation Roadmap

### Phase 1: Foundation (Months 1-2)
- Set up Kafka/Kinesis ingestion
- Implement basic streaming pipeline
- Deploy data warehouse

### Phase 2: Analytics (Months 3-4)
- Build dimensional model
- Create materialized views
- Implement dashboards

### Phase 3: Advanced Features (Months 5-6)
- Add ML-based anomaly detection
- Implement automated remediation
- Advanced self-service analytics

### Success Metrics
- Mean time to detection: < 5 minutes
- False positive rate: < 5%
- Query performance: P99 < 3 seconds
- System availability: > 99.95%

---

## Appendix: Design Decisions Summary

| Decision | Choice | Rationale |
|----------|--------|-----------|
| Architecture | Lambda | Reprocessing capability, cost optimization |
| Schema | Star | Balance flexibility and performance |
| Processing | ELT | Leverage warehouse compute |
| Storage | Lakehouse | Combine performance with flexibility |
| Streaming | Kafka | Proven scale, exactly-once semantics |
| Warehouse | Redshift | Cost-effective for structured analytics |
| Orchestration | Airflow | Mature, extensive operator library |
| Monitoring | CloudWatch | Native AWS integration |

---

*This architecture supports 100M+ events/day with 5-minute metric freshness, providing a robust foundation for metrics alerting and root cause analysis at scale.*