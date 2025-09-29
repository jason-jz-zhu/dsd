# Real-Time Ad Click Streaming Pipeline Architecture (Spark-Based)

## Architecture Overview

This document presents a complete streaming architecture for processing 1-2M ad click events daily with sub-second latency using Apache Spark Structured Streaming as the core processing engine.

## System Requirements

- **Throughput**: 50K events/minute peak (833 events/sec)
- **Latency**: < 500ms p99 end-to-end
- **Daily Volume**: 1-2M events (600MB-1GB)
- **Processing Guarantee**: Exactly-once semantics
- **Attribution Window**: 24-hour click attribution
- **Data Freshness**: Real-time dashboards with 1-second refresh

## Mermaid Architecture Diagram

```mermaid
flowchart TB
  subgraph subGraph0["Data Sources"]
    DS1[("DoubleClick<br>Ad Server")]
    DS2[("Mobile/Web<br>SDK Events")]
    DS3[("Third-Party<br>Ad Networks")]
    DS4[("Campaign<br>Management APIs")]
  end

  subgraph subGraph1["Ingestion Layer"]
    CDC["CDC Connector<br>Debezium"]
    WH["Webhook<br>Receiver"]
    K1["Kafka Topic<br>impressions"]
    K2["Kafka Topic<br>clicks"]
    K3["Kafka Topic<br>conversions"]
    SR["Schema Registry<br>Avro Schemas"]
  end

  subgraph subGraph2["Stream Processing - Spark Structured Streaming"]
    SP1["Spark Streaming<br>Deduplication<br>Watermarking"]
    SP2["Spark Streaming<br>Stream-Stream Join<br>Attribution Logic"]
    SP3["Spark Streaming<br>Session Windows<br>User Journey"]
    SP4["Spark Streaming<br>Sliding Windows<br>Real-time Metrics"]
    SC["State Store<br>RocksDB<br>Checkpointing"]
    DQ1["Data Quality<br>Validator<br>Schema Check"]
  end

  subgraph subGraph3["Enrichment Layer"]
    CS["Campaign Store<br>Redis Cache"]
    US["User Store<br>DynamoDB"]
    GS["Geo Service<br>IP to Location"]
    ML["ML Service<br>Fraud Detection<br>Anomaly Score"]
  end

  subgraph subGraph4["Storage Layer - Lambda Architecture"]
    RD[("Redis<br>Hot Data<br>< 1 hour")]
    DR[("Apache Druid<br>Warm Data<br>1hr - 7 days")]
    DL[("Delta Lake<br>Cold Data<br>Bronze/Silver/Gold")]
    CP[("Checkpoint Store<br>S3/GCS")]
  end

  subgraph subGraph5["Serving Layer"]
    BQ[("BigQuery<br>Analytics<br>Aggregated Data")]
    ES[("ElasticSearch<br>Search Index<br>Ad Events")]
    TS[("TimeStream<br>Time Series<br>Metrics")]
    OLAP["OLAP Cube<br>Pre-aggregated<br>Metrics"]
  end

  subgraph subGraph6["API & Access Layer"]
    API["REST API<br>Gateway"]
    GQL["GraphQL<br>Flexible Queries"]
    WS["WebSocket<br>Real-time Feed"]
    DASH["Dashboard<br>Grafana/Tableau"]
  end

  subgraph subGraph7["Orchestration & Governance"]
    AIR["Airflow<br>Batch Reconciliation"]
    CAT["Data Catalog<br>Glue/DataHub"]
    LIN["Lineage Tracking<br>DataHub"]
    MON["Monitoring<br>Prometheus"]
    ALR["Alerting<br>PagerDuty"]
  end

  subgraph subGraph8["Data Quality & Recovery"]
    DLQ["Dead Letter Queue<br>Failed Events"]
    REP["Replay Service<br>Event Recovery"]
    REC["Reconciliation<br>Batch vs Stream"]
    AUD["Audit Log<br>All Operations"]
  end

  %% Data Flow - Ingestion
  DS1 --> CDC
  DS2 --> WH
  DS3 --> WH
  DS4 --> CDC

  CDC --> K1 & K2
  WH --> K2 & K3

  %% Schema Registry connections
  K1 -.-> SR
  K2 -.-> SR
  K3 -.-> SR

  %% Stream Processing
  K1 --> SP1
  K2 --> SP1
  K3 --> SP1

  SP1 --> DQ1
  DQ1 --> SP2
  DQ1 --> DLQ

  SP2 --> SP3 & SP4

  %% State Management
  SP1 -.-> SC
  SP2 -.-> SC
  SP3 -.-> SC
  SP4 -.-> SC
  SC --> CP

  %% Enrichment
  SP2 -.-> CS & US & GS
  SP3 -.-> ML

  CS -.-> SP2
  US -.-> SP2
  GS -.-> SP2
  ML -.-> SP3

  %% Storage Layer
  SP2 --> RD & DR & DL
  SP3 --> DR & DL
  SP4 --> RD & TS

  %% Batch Reconciliation
  DL --> BQ
  AIR --> DL
  AIR -.-> REC
  REC -.-> DL & BQ

  %% Serving Layer
  DR --> BQ & ES
  DL --> BQ & ES
  RD --> API
  TS --> API
  BQ --> OLAP
  OLAP --> API

  %% API Layer
  API --> DASH & WS
  GQL --> DASH
  ES -.-> API
  ES -.-> GQL

  %% Monitoring & Governance
  SP1 -.-> MON
  SP2 -.-> MON
  SP3 -.-> MON
  SP4 -.-> MON
  MON --> ALR

  CAT -.-> DL & BQ & ES
  LIN -.-> SP1 & SP2 & SP3 & SP4

  %% Error Handling
  DLQ --> REP
  REP --> K1 & K2
  AUD -.-> All

  %% Style Classes
  DS1:::dataSource
  DS2:::dataSource
  DS3:::dataSource
  DS4:::dataSource

  CDC:::streaming
  WH:::streaming
  K1:::streaming
  K2:::streaming
  K3:::streaming
  SR:::governance

  SP1:::processing
  SP2:::processing
  SP3:::processing
  SP4:::processing
  SC:::storage
  DQ1:::processing

  CS:::storage
  US:::storage
  GS:::processing
  ML:::processing

  RD:::storage
  DR:::storage
  DL:::storage
  CP:::storage

  BQ:::storage
  ES:::storage
  TS:::storage
  OLAP:::processing

  API:::ui
  GQL:::ui
  WS:::ui
  DASH:::ui

  AIR:::governance
  CAT:::governance
  LIN:::governance
  MON:::governance
  ALR:::governance

  DLQ:::governance
  REP:::processing
  REC:::processing
  AUD:::governance

  classDef dataSource fill:#e1f5fe,stroke:#01579b,stroke-width:2px
  classDef storage fill:#fff3e0,stroke:#e65100,stroke-width:2px
  classDef processing fill:#f3e5f5,stroke:#4a148c,stroke-width:2px
  classDef ui fill:#e8f5e9,stroke:#1b5e20,stroke-width:2px
  classDef governance fill:#f5f5f5,stroke:#424242,stroke-width:1px
  classDef streaming fill:#fce4ec,stroke:#880e4f,stroke-width:2px
```

## Architecture Components

### Data Sources
- **DoubleClick Ad Server**: Primary source of impression and click events
- **Mobile/Web SDK**: Direct event streaming from client applications
- **Third-Party Networks**: External ad network integrations
- **Campaign APIs**: Campaign metadata and configuration

### Ingestion Layer
- **Kafka Topics**: Separate topics for impressions, clicks, and conversions
  - Partitioning: 12 partitions for impressions, 8 for clicks
  - Replication Factor: 3 for fault tolerance
  - Retention: 72 hours for replay capability
- **Schema Registry**: Centralized Avro schema management with versioning
- **CDC (Debezium)**: Real-time database change capture

### Stream Processing (Spark Structured Streaming)
- **Deduplication**: Event-ID based with 48-hour window
- **Stream-Stream Joins**: Click attribution with 24-hour window
- **Session Windows**: 30-minute gap for user journey analysis
- **Sliding Windows**: 5-minute windows sliding every minute for smooth metrics
- **State Management**: RocksDB for large state (>10GB capacity)
- **Checkpointing**: Every 10 seconds for fault tolerance
- **Watermarking**: 30-second late arrival tolerance

### Enrichment Services
- **Redis Cache**: Campaign metadata with 1-hour TTL
- **DynamoDB**: User profiles and preferences
- **Geo Service**: IP-to-location enrichment
- **ML Service**: Real-time fraud scoring and anomaly detection

### Storage Layer (Lambda Architecture)

#### Speed Layer (Hot Path)
- **Redis**: Sub-second queries for last hour
- **TimeStream**: Time-series metrics with automatic rollups

#### Serving Layer (Warm Path)
- **Apache Druid**: 1-minute to 7-day aggregations
- **Pre-computed OLAP cubes**: Common query patterns

#### Batch Layer (Cold Path)
- **Delta Lake**: Medallion architecture (Bronze → Silver → Gold)
- **BigQuery**: Analytics warehouse for complex queries

### Data Quality & Recovery
- **Dead Letter Queue**: Failed event storage with metadata
- **Replay Service**: Event reprocessing capability
- **Reconciliation**: Hourly batch vs stream validation
- **Audit Logging**: Complete operation trail

### Monitoring & Governance
- **Prometheus + Grafana**: Real-time metrics and dashboards
- **DataHub**: Data lineage and catalog
- **Airflow**: Batch reconciliation and maintenance jobs
- **PagerDuty**: Critical alert escalation

## Processing Guarantees

### Exactly-Once Semantics
- Idempotent producers with transaction IDs
- Checkpoint-based recovery
- Deduplication at multiple stages

### Late Data Handling
- 30-second watermarks for normal late arrivals
- 5-minute allowed lateness for extreme cases
- Separate late-arrival processing job

### Failure Recovery
- Automatic checkpoint restoration (< 2 minutes)
- Kafka offset management for replay
- Multi-zone deployment for high availability

## Performance Characteristics

### Latency Targets
- **p50**: 120ms
- **p95**: 350ms
- **p99**: 480ms (meets < 500ms SLA)

### Throughput
- **Sustained**: 45,000 events/minute
- **Peak**: 50,000 events/minute
- **Burst**: 60,000 events/minute (with auto-scaling)

### State Size
- **Deduplication State**: ~50MB for 1.5M daily events
- **Session State**: ~200MB for 100K active users
- **Window State**: ~1.5GB for 5-minute windows
- **Total with Overhead**: ~3GB per executor

## Scaling Strategy

### Auto-scaling Triggers
- Kafka lag > 10,000 messages
- Processing latency > 400ms p95
- CPU utilization > 70%
- Memory usage > 80%

### Scaling Limits
- **Min Executors**: 3
- **Max Executors**: 20
- **Scale-up Rate**: 2 executors/minute
- **Scale-down Rate**: 1 executor/5 minutes

## Cost Optimization

### Resource Allocation
- **Spark Cluster**: 12 cores minimum, 48 cores maximum
- **Memory**: 24GB minimum, 96GB maximum
- **Storage**: 500GB SSD for state, 10TB for Delta Lake

### Monthly Cost Estimate
- **Compute (Spark + Kafka)**: $1,200
- **Storage (Redis + Druid + Delta)**: $950
- **Network & Egress**: $80
- **Monitoring & Logging**: $200
- **Total**: ~$2,430/month

## Disaster Recovery

### Backup Strategy
- State snapshots every 6 hours
- Savepoint retention: 7 days
- Kafka retention: 72 hours for replay

### Recovery Procedures
- **Region Failure**: Cross-region replication with 5-minute RTO
- **State Corruption**: Restore from last savepoint
- **Data Loss**: Replay from Kafka with exactly-once guarantees

## Migration Path from Batch

### Phase 1: Shadow Mode (Week 1-2)
- Run streaming pipeline in parallel with batch
- Compare outputs for validation
- No production traffic

### Phase 2: Canary Deployment (Week 3-4)
- Route 10% of traffic to streaming
- Monitor metrics and data quality
- Gradual increase to 50%

### Phase 3: Full Migration (Week 5-6)
- 100% traffic on streaming pipeline
- Batch pipeline as backup
- Daily reconciliation

### Phase 4: Decommission Batch (Week 7-8)
- Remove batch dependencies
- Archive historical batch code
- Document lessons learned

## Key Design Decisions

1. **Spark over Flink**: Better ecosystem integration, easier operational management
2. **Kafka over Pub/Sub**: Superior ordering guarantees and exactly-once semantics
3. **Delta Lake over Iceberg**: Better Spark integration and performance
4. **Lambda over Kappa Architecture**: Batch reconciliation for guaranteed accuracy
5. **RocksDB State Backend**: Handles large state with durability
6. **Sliding over Tumbling Windows**: Smoother metrics despite higher computation

## Success Metrics

- **Data Freshness**: < 1 minute end-to-end
- **Processing Accuracy**: 99.99% (validated by reconciliation)
- **System Availability**: 99.95% uptime
- **Cost Efficiency**: < $3K/month for 2M events/day
- **Alert Response Time**: < 5 seconds for anomalies