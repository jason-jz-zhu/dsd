# Atlassian Unified Analytics Architecture - Mermaid Diagram

## Architecture Overview

This diagram represents the complete Atlassian Unified Analytics Architecture, implementing a Lambda architecture pattern with both batch and streaming paths converging into a unified lakehouse.

## System Architecture Diagram

```mermaid
---
config:
  layout: fixed
---
flowchart TB
  subgraph subGraph0["Data Sources"]
    DS1[("Jira<br>PostgreSQL")]
    DS2[("Confluence<br>PostgreSQL")]
    DS3[("Trello<br>MongoDB")]
    DS4[("Bitbucket<br>Git Events")]
    DS5[("Mobile/Web<br>Events")]
    DS6[("SaaS APIs<br>External")]
  end

  subgraph subGraph1["Ingestion Layer"]
    CDC1["AWS DMS<br>CDC Pipeline"]
    CDC2["Debezium<br>MongoDB CDC"]
    K1["Kafka/MSK<br>Event Bus"]
    KIN["Kinesis Streams<br>1000 shards"]
    FT["Fivetran<br>API Connector"]
    WH["Git Webhooks"]
  end

  subgraph subGraph2["Landing & Bronze Layer"]
    S3L["S3 Raw Landing<br>JSON/Avro"]
    BRZ[("Delta Lake Bronze<br>s3://analytics-lake/bronze/<br>Schema-on-read")]
    FL["Flink Streaming<br>Real-time Processing"]
    LAM["Lambda Functions<br>Light Processing"]
  end

  subgraph subGraph3["Silver Layer - Cleansing"]
    DBR["Databricks/EMR<br>Spark Processing"]
    SLV[("Delta Lake Silver<br>s3://analytics-lake/silver/<br>Deduped & Validated")]
    DQ["Data Quality<br>Great Expectations"]
    FS[("Feature Store<br>ML Features")]
  end

  subgraph subGraph4["Gold Layer - Business"]
    GLD[("Delta Lake Gold<br>s3://analytics-lake/gold/<br>Star Schema")]
    AGG["Pre-aggregated<br>Materialized Views"]
    ML["ML Platform<br>SageMaker"]
  end

  subgraph subGraph5["Serving Layer"]
    RS[("Redshift RA3<br>OLAP Workloads")]
    ATH["Athena<br>Ad-hoc Queries"]
    OS[("OpenSearch<br>Full-text Search")]
    CUBE["Cube.js<br>Semantic Layer"]
    API["Analytics APIs<br>Customer Portal"]
  end

  subgraph subGraph6["Orchestration & Governance"]
    AIR["Apache Airflow<br>MWAA"]
    GLU["AWS Glue<br>Data Catalog"]
    DH["DataHub<br>Lineage Tracking"]
    LF["Lake Formation<br>Access Control"]
    CW["CloudWatch<br>Monitoring"]
    DLQ["Dead Letter Queue<br>Failed Events"]
  end

  subgraph subGraph7["Visualization & Access"]
    QS["QuickSight<br>Embedded Analytics"]
    GRAF["Grafana<br>Operational Dashboards"]
    PORT["Customer Portal<br>External Access"]
    DBT["dbt<br>Transformation Layer"]
  end

  subgraph subGraph8["Security & Compliance"]
    KMS["KMS<br>Encryption Keys"]
    IAM["IAM/STS<br>Access Control"]
    CT["CloudTrail<br>Audit Logs"]
    GDPR["GDPR Engine<br>Crypto-shredding"]
  end

  %% Data Flow Connections
  DS1 --> CDC1
  DS2 --> CDC1
  DS3 --> CDC2
  DS4 --> WH
  DS5 --> KIN
  DS6 --> FT

  CDC1 --> K1
  CDC2 --> K1
  WH --> K1
  FT --> S3L

  K1 --> FL & S3L
  KIN --> FL & LAM

  FL --> S3L
  LAM --> S3L
  S3L --> BRZ

  BRZ --> DBR
  DBR --> DQ
  DQ --> SLV
  DBR --> FS

  SLV --> GLD
  FS --> ML
  GLD --> AGG

  AGG --> RS & ATH & OS
  GLD --> RS & ATH & OS

  RS --> CUBE
  ATH --> CUBE
  OS --> API
  CUBE --> API

  API --> QS & GRAF & PORT

  %% Orchestration connections
  AIR -.-> DBR & DQ
  GLU -.-> BRZ & SLV & GLD
  DH -.-> DBR
  LF -.-> RS & ATH
  CW -.-> FL & DBR & RS

  %% Security connections
  KMS -.-> S3L & BRZ & SLV & GLD
  IAM -.-> API & RS
  CT -.-> API
  GDPR -.-> SLV & GLD

  %% DBT connections
  DBT --> SLV & GLD

  %% DLQ for error handling
  FL --> DLQ
  LAM --> DLQ
  K1 --> DLQ

  %% Style definitions
  DS1:::dataSource
  DS2:::dataSource
  DS3:::dataSource
  DS4:::dataSource
  DS5:::dataSource
  DS6:::dataSource

  CDC1:::streaming
  CDC2:::streaming
  K1:::streaming
  KIN:::streaming
  FT:::streaming
  WH:::streaming

  S3L:::storage
  BRZ:::storage
  SLV:::storage
  GLD:::storage
  FS:::storage
  RS:::storage
  OS:::storage

  FL:::processing
  LAM:::processing
  DBR:::processing
  DQ:::processing
  AGG:::processing
  ML:::processing
  ATH:::processing
  CUBE:::processing
  DBT:::processing

  API:::ui
  QS:::ui
  GRAF:::ui
  PORT:::ui

  AIR:::governance
  GLU:::governance
  DH:::governance
  LF:::governance
  CW:::governance
  DLQ:::governance

  KMS:::security
  IAM:::security
  CT:::security
  GDPR:::security

  classDef dataSource fill:#e1f5fe,stroke:#01579b,stroke-width:2px
  classDef storage fill:#fff3e0,stroke:#e65100,stroke-width:2px
  classDef processing fill:#f3e5f5,stroke:#4a148c,stroke-width:2px
  classDef streaming fill:#fce4ec,stroke:#880e4f,stroke-width:2px
  classDef ui fill:#e8f5e9,stroke:#1b5e20,stroke-width:2px
  classDef governance fill:#f5f5f5,stroke:#424242,stroke-width:1px
  classDef security fill:#ffe0b2,stroke:#ef6c00,stroke-width:2px
```

## Key Architecture Components

### Data Sources
- **Jira & Confluence**: PostgreSQL databases with CDC via AWS DMS
- **Trello**: MongoDB with Debezium CDC
- **Bitbucket**: Git events via webhooks
- **Mobile/Web Events**: Direct streaming via Kinesis SDK
- **External APIs**: Ingested via Fivetran

### Ingestion Strategy
- **Real-time Path**: Kinesis Streams (1000 shards) for < 1 minute latency
- **CDC Pipeline**: DMS for PostgreSQL, Debezium for MongoDB
- **Event Bus**: Kafka/MSK for reliable event streaming

### Medallion Architecture
1. **Bronze Layer**: Raw data in S3, schema-on-read, 90-day retention
2. **Silver Layer**: Cleansed, deduped, validated Delta tables
3. **Gold Layer**: Business-ready star schema with pre-aggregations

### Processing
- **Stream Processing**: Apache Flink for real-time analytics
- **Batch Processing**: Databricks/EMR Spark for daily aggregations
- **Data Quality**: Great Expectations framework for validation

### Serving Layer
- **OLAP**: Redshift RA3 for analytical workloads
- **Ad-hoc**: Athena for exploratory queries
- **Search**: OpenSearch for full-text capabilities
- **Semantic Layer**: Cube.js for consistent metrics

### Security & Compliance
- **Encryption**: SSE-KMS for data at rest, TLS 1.3 in transit
- **Access Control**: IAM with row-level security for multi-tenancy
- **GDPR**: Crypto-shredding for right-to-erasure compliance
- **Audit**: CloudTrail logging for all access

### External Access
- **Analytics APIs**: RESTful APIs with tenant isolation
- **Customer Portal**: Secure external access with OAuth 2.0
- **Embedded Analytics**: QuickSight dashboards for customers

## Performance Targets
- **Data Freshness**: < 1 minute for streaming, < 2 hours for batch
- **Availability**: 99.9% uptime SLO
- **Scale**: 10TB/day ingestion, 500M+ MAU
- **Cost**: < $0.50 per active user per month

## Technology Stack Summary
- **Cloud**: AWS (primary), multi-region deployment
- **Storage**: S3 + Delta Lake
- **Streaming**: Kafka/MSK, Kinesis
- **Processing**: Spark, Flink, Databricks
- **Analytics**: Redshift, Athena, OpenSearch
- **Orchestration**: Apache Airflow (MWAA)
- **Governance**: DataHub, AWS Glue Catalog
- **Visualization**: QuickSight, Grafana
- **Transformation**: dbt