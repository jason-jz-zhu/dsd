# Ad Click Analysis ETL Pipeline Architecture

## 1) **Assumptions & Constraints**
- Daily volume: 1-2M records (600MB-1GB raw data assuming ~500 bytes/record)
- Peak hourly ingestion: 100K records
- Cloud: GCP (primary) with AWS alternative mappings
- Budget: $5-10K/month for compute/storage
- Compliance: GDPR/CCPA for user privacy
- SLA: Daily batch ready by 6 AM for business reporting
- Data arrives in hourly files throughout the day
- 5% late-arriving data expected within 24-48 hours
- Schema changes quarterly (new ad platforms/fields)

## 2) **Requirements**

**Functional:**
- Daily ingestion of impression/click logs from DoubleClick
- Join impressions with clicks (attribution window: 24 hours)
- Enrich with campaign metadata
- Generate campaign performance metrics
- User journey analysis
- Geographic performance analytics

**Non-functional:**
- Processing latency: < 2 hours end-to-end
- Data freshness: T+1 day for reports
- Retention: Raw (90 days), Processed (1 year), Aggregated (3 years)
- Accuracy: 99.9% deduplication accuracy
- Cost target: < $10K/month

## 3) **High-Level Architecture**

The pipeline follows a medallion architecture (Bronze/Silver/Gold) with daily batch ingestion from GCS/S3 using Spark on Dataproc. Raw logs land in Bronze as append-only partitioned tables, undergo cleansing/joining/enrichment in Silver, and aggregate into Gold for BI consumption via BigQuery. Delta Lake provides ACID guarantees and schema evolution capabilities.

```
[DoubleClick Logs]
        |
    [GCS Landing]
        |
    [Spark Ingestion]---->[Quality Checks]---->[DLQ]
        |                                         |
    [Bronze/Raw]                            [Replay Queue]
        |
    [Spark Transform]
        |
    [Silver/Processed]
        |
    [Spark Aggregate]
        |
    [Gold/Analytics]---->[BigQuery]---->[Looker/APIs]
        |
    [Data Catalog/Lineage/Governance]
```

## 4) **Ingestion Strategy (Batch vs Streaming; ETL vs ELT)**

**Choice: Batch ELT with hourly micro-batches**
- **Why**: 1M records/day = ~42K/hour average, perfect for batch processing
- **File arrival**: Hourly JSON/CSV files land in `gs://raw-ad-logs/yyyy/mm/dd/hh/`
- **Ingestion pattern**:
  - Airflow triggers hourly Spark job
  - Files moved to `processed/` after successful ingestion
  - Failed files moved to `error/` with metadata
- **Deduplication key**: `event_id` (UUID from source)
- **Partitioning**: By `event_date` for efficient pruning
- **Late data handling**: Separate "late-arrival" job runs every 6 hours

## 5) **Storage Design (Lake, Warehouse, Lakehouse)**

**Architecture: Lakehouse with Delta Lake + BigQuery serving layer**

### Data Tiers:
```
Bronze (Raw): Schema-on-read, append-only
Silver (Curated): Schema-on-write, deduplicated, validated
Gold (Serving): Pre-aggregated, optimized for queries
```

### Table Formats:
- **Bronze/Silver**: Delta Lake (ACID, time travel, schema evolution)
- **Gold**: BigQuery native tables (columnar, serverless)

### Partitioning Strategy:
- **Bronze**: Partition by `ingestion_date`, cluster by `event_hour`
- **Silver**: Partition by `event_date`, Z-order by `campaign_id`, `user_id`
- **Gold**: Partition by `date`, cluster by `campaign_id`, `geo_country`

### Data Model (Star Schema):
```sql
-- Fact Table
fact_ad_events (
    event_id STRING PRIMARY KEY,
    event_timestamp TIMESTAMP,
    event_date DATE,
    event_type STRING, -- 'impression' or 'click'
    user_id STRING,
    session_id STRING,
    campaign_key INT,
    creative_key INT,
    placement_key INT,
    device_key INT,
    geo_key INT,
    impression_cost DECIMAL(10,4),
    click_revenue DECIMAL(10,4),
    attribution_window_hours INT
) PARTITIONED BY event_date
CLUSTERED BY campaign_key, user_id;

-- Dimension Tables
dim_campaign (
    campaign_key INT PRIMARY KEY,
    campaign_id STRING,
    campaign_name STRING,
    advertiser_id STRING,
    budget DECIMAL(12,2),
    start_date DATE,
    end_date DATE,
    status STRING
);

dim_geo (
    geo_key INT PRIMARY KEY,
    country STRING,
    region STRING,
    city STRING,
    postal_code STRING
);
```

## 6) **Processing & Orchestration**

### Batch Pipeline (PySpark):
```python
# Silver Layer Processing
def process_silver_layer(spark, bronze_path, silver_path, process_date):
    # Read bronze data
    impressions = spark.read.format("delta").load(f"{bronze_path}/impressions")
    clicks = spark.read.format("delta").load(f"{bronze_path}/clicks")

    # Deduplicate
    impressions_dedup = impressions \
        .dropDuplicates(['event_id']) \
        .withWatermark("event_timestamp", "48 hours")

    # Join with 24-hour attribution window
    joined = impressions_dedup.alias("i").join(
        clicks.alias("c"),
        (col("i.user_id") == col("c.user_id")) &
        (col("c.event_timestamp").between(
            col("i.event_timestamp"),
            col("i.event_timestamp") + expr("INTERVAL 24 HOURS")
        )),
        "left"
    )

    # Write with MERGE for upserts
    joined.write \
        .format("delta") \
        .mode("overwrite") \
        .option("replaceWhere", f"event_date = '{process_date}'") \
        .save(silver_path)
```

### Orchestration (Airflow DAG):
```python
@dag(
    schedule_interval="0 */1 * * *",  # Hourly
    catchup=True,
    max_active_runs=2
)
def ad_click_etl():
    check_files = GCSFileExistenceSensor(
        bucket='raw-ad-logs',
        prefix=f'{{{{ ds }}}}/{{{{ execution_date.hour }}}}/'
    )

    bronze_ingestion = DataprocSubmitJobOperator(
        job={
            'pyspark_job': {
                'main_python_file_uri': 'gs://etl-scripts/bronze_ingestion.py',
                'args': ['{{ ds }}', '{{ execution_date.hour }}']
            }
        }
    )

    silver_processing = DataprocSubmitJobOperator(
        job={
            'pyspark_job': {
                'main_python_file_uri': 'gs://etl-scripts/silver_processing.py',
                'args': ['{{ ds }}']
            }
        },
        trigger_rule='all_success'
    )

    gold_aggregation = BigQueryOperator(
        sql="""
        MERGE gold.campaign_daily_metrics t
        USING (
            SELECT
                event_date,
                campaign_id,
                COUNT(DISTINCT user_id) as unique_users,
                SUM(CASE WHEN event_type = 'impression' THEN 1 ELSE 0 END) as impressions,
                SUM(CASE WHEN event_type = 'click' THEN 1 ELSE 0 END) as clicks,
                SUM(impression_cost) as total_cost,
                SUM(click_revenue) as total_revenue
            FROM silver.fact_ad_events
            WHERE event_date = '{{ ds }}'
            GROUP BY 1, 2
        ) s
        ON t.event_date = s.event_date AND t.campaign_id = s.campaign_id
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """
    )

    check_files >> bronze_ingestion >> silver_processing >> gold_aggregation
```

## 7) **Governance, Security, Quality**

### Data Quality Framework:
```python
# Great Expectations-style checks
quality_checks = {
    "schema": {
        "required_columns": ["event_id", "user_id", "campaign_id", "event_timestamp"],
        "data_types": {"event_timestamp": "timestamp", "impression_cost": "decimal"}
    },
    "nulls": {
        "non_nullable": ["event_id", "event_timestamp", "event_type"]
    },
    "ranges": {
        "impression_cost": (0, 100),  # $0-$100 per impression
        "click_revenue": (0, 1000)    # $0-$1000 per click
    },
    "volume": {
        "daily_min": 500000,
        "daily_max": 3000000,
        "alert_on_drift": 0.5  # Alert if 50% change
    },
    "duplicates": {
        "unique_keys": ["event_id"],
        "composite_keys": [["user_id", "campaign_id", "event_timestamp"]]
    }
}

def run_quality_checks(df, checks):
    failures = []
    # Check for duplicates
    dup_count = df.groupBy("event_id").count().filter("count > 1").count()
    if dup_count > 0:
        failures.append(f"Found {dup_count} duplicate event_ids")

    # Check nulls
    for col in checks["nulls"]["non_nullable"]:
        null_count = df.filter(col(col).isNull()).count()
        if null_count > 0:
            failures.append(f"Found {null_count} nulls in {col}")

    if failures:
        # Write to DLQ
        df.filter(quality_failed_condition).write.format("delta").save("gs://dlq/ad-events/")
        raise DataQualityException(failures)

    return df
```

### Governance:
- **Catalog**: Google Data Catalog with automated discovery
- **Lineage**: OpenLineage integration tracking Bronze→Silver→Gold
- **PII Handling**: Hash user_id, tokenize email/IP addresses
- **Retention**: Automated deletion after retention period
- **Access Control**: Column-level security for PII fields

## 8) **Scalability, Performance & Cost**

### Performance Optimizations:
- **File Sizing**: Compact small files to 128-256MB Parquet files
- **Z-Ordering**: Monthly optimization on frequently filtered columns
- **Caching**: Materialize hot aggregations in memory
- **Partition Pruning**: Always filter on partition columns first

```python
# Optimization job
def optimize_tables():
    spark.sql("""
        OPTIMIZE silver.fact_ad_events
        ZORDER BY (campaign_id, user_id)
        WHERE event_date >= current_date - 7
    """)

    spark.sql("""
        VACUUM silver.fact_ad_events RETAIN 168 HOURS
    """)
```

### Cost Optimization:
- **Storage**:
  - Bronze: Standard storage ($0.02/GB/month)
  - Silver: Standard with lifecycle to Nearline after 30 days
  - Gold: BigQuery with 90-day time travel
- **Compute**:
  - Use preemptible/spot instances (70% cost savings)
  - Autoscaling Dataproc clusters (2-10 nodes)
  - Schedule heavy aggregations during off-peak

## 9) **Design Trade-offs & Principles**

- **Batch vs Streaming**: Chose hourly batch for simplicity over real-time complexity
- **Delta Lake vs Iceberg**: Delta for better Spark integration, despite Iceberg's multi-engine support
- **ELT vs ETL**: ELT to leverage cloud warehouse compute and simplify pipeline
- **Consistency vs Availability**: Favor consistency with retries over always-available partial data
- **Cost vs Performance**: Accept T+1 latency to reduce streaming infrastructure costs by 60%

## 10) **Fault Tolerance & Ops Runbook**

| Failure | Protection | Operator Action |
| --- | --- | --- |
| Source file corrupted | Schema validation + quarantine | Move to error/, notify upstream |
| Duplicate events | Dedup by event_id + idempotent writes | None; handled automatically |
| Late arriving data | 48-hour watermark + daily reconciliation | Run catch-up job if > 5% late |
| Schema change | Delta schema evolution + registry | Update downstream consumers |
| Spark job failure | 3 retries with exponential backoff | Check logs, increase memory if OOM |
| Data quality failure | Write to DLQ + alert | Investigate pattern, fix & replay |
| Storage quota exceeded | 80% threshold alerts | Trigger early archival job |
| BigQuery slot exhaustion | Query queuing + priorities | Reschedule or add slots |

## 11) **Back-of-Envelope Estimations**

```
Daily Volume:
- Records: 1M impressions + 50K clicks = 1.05M records
- Raw size: 1.05M × 500 bytes = 525 MB/day
- Compressed Parquet: ~100 MB/day
- Monthly storage growth: 3 GB compressed

Processing:
- Spark cluster: 4 nodes × 8 cores = 32 cores
- Processing rate: 10K records/sec/core
- Total time: 1.05M / (32 × 10K) = 3.3 seconds (compute only)
- With I/O + joins: ~5 minutes per daily batch

BigQuery:
- Slots needed: 1.05M records × 10 slot-ms/record = 10.5M slot-ms
- Query time: 10.5M / 2000 slots = 5.25 seconds

Cost (Monthly):
- Storage: 90GB × $0.02 = $1.80
- Dataproc: 4 nodes × 2 hrs/day × 30 days × $0.20 = $48
- BigQuery: 3TB scanned × $5/TB = $15
- Airflow: Managed service = $300
- Total: ~$365/month (well under $10K budget)
```

## 12) **Service Mappings**

### Primary (GCP):
- **Ingestion**: Cloud Storage + Dataflow/Dataproc
- **Processing**: Dataproc (Spark) + Cloud Composer (Airflow)
- **Storage**: GCS (Delta Lake) + BigQuery
- **Catalog**: Data Catalog + Dataplex
- **Monitoring**: Cloud Monitoring + Cloud Logging
- **Security**: Cloud KMS + IAM + VPC Service Controls

### Alternative (AWS):
- **Ingestion**: S3 + Glue/EMR
- **Processing**: EMR (Spark) + MWAA (Airflow)
- **Storage**: S3 (Delta Lake) + Redshift
- **Catalog**: Glue Catalog + Lake Formation
- **Monitoring**: CloudWatch + X-Ray
- **Security**: KMS + IAM + PrivateLink

## 13) **Deliverables**

### Architecture Summary (148 words):
The ad click analysis pipeline processes 1M+ daily records through a medallion architecture using batch ELT. Raw DoubleClick logs land hourly in GCS, triggering Spark jobs on Dataproc that ingest into Bronze Delta tables. Silver layer performs deduplication using event_id, joins impressions with clicks within 24-hour attribution windows, and enriches with campaign metadata. Gold layer aggregates metrics by campaign, user, and geography, served via BigQuery for Looker dashboards. Data quality checks validate schema, nulls, ranges, and volumes, routing failures to DLQ. Performance optimizations include Z-ordering on campaign_id/user_id, 128MB Parquet file targets, and partition pruning on event_date. Governance employs Data Catalog for discovery, column-level security for PII, and 90-day/1-year/3-year retention tiers. The architecture prioritizes simplicity with hourly batch over streaming, achieving <2-hour SLA at $365/month, 95% below budget.

### ASCII Diagram:
```
[DoubleClick API/Logs]
         |
    [GCS Landing]
    /     |     \
[Bronze] [DQ] [Archive]
   |      |      |
[Spark Processing]
   |            |
[Silver]  [Error/DLQ]
   |
[Gold/BigQuery]
   |        |
[Looker] [APIs]
```

### Table Schemas (DDL):
```sql
-- Bronze Layer (Delta Lake)
CREATE TABLE IF NOT EXISTS bronze.impressions (
    raw_data STRING,
    ingestion_timestamp TIMESTAMP,
    source_file STRING,
    ingestion_date DATE GENERATED ALWAYS AS (CAST(ingestion_timestamp AS DATE))
) USING DELTA
PARTITIONED BY (ingestion_date)
LOCATION 'gs://datalake/bronze/impressions';

-- Silver Layer (Delta Lake)
CREATE TABLE IF NOT EXISTS silver.fact_ad_events (
    event_id STRING NOT NULL,
    event_timestamp TIMESTAMP NOT NULL,
    event_date DATE NOT NULL,
    event_type STRING NOT NULL,
    user_id STRING,
    session_id STRING,
    campaign_id STRING,
    creative_id STRING,
    placement_id STRING,
    device_type STRING,
    country STRING,
    impression_cost DECIMAL(10,4),
    click_revenue DECIMAL(10,4),
    processed_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
) USING DELTA
PARTITIONED BY (event_date)
CLUSTERED BY (campaign_id, user_id)
LOCATION 'gs://datalake/silver/fact_ad_events';

-- Gold Layer (BigQuery)
CREATE OR REPLACE TABLE gold.campaign_daily_metrics
PARTITION BY event_date
CLUSTER BY campaign_id AS (
    event_date DATE,
    campaign_id STRING,
    impressions INT64,
    clicks INT64,
    unique_users INT64,
    ctr FLOAT64,
    total_cost NUMERIC,
    total_revenue NUMERIC,
    roi FLOAT64
);
```

### Partitioning/Clustering Plan:
- **Bronze**: Partition by ingestion_date (daily), no clustering
- **Silver**: Partition by event_date, cluster by campaign_id + user_id
- **Gold**: Partition by date, cluster by campaign_id for BI queries

### DQ Checklist:
- [ ] Schema validation (required fields present)
- [ ] Event_id uniqueness check
- [ ] Timestamp range validation (not future, not >30 days old)
- [ ] Cost/revenue bounds check ($0-100 CPM)
- [ ] Volume anomaly detection (±50% daily variance)
- [ ] Null checks on critical fields
- [ ] Referential integrity (campaign_id exists)
- [ ] Format validation (UUID event_id, ISO timestamp)

### Runbook Snippet:
```yaml
alerts:
  - name: etl_job_failure
    condition: dataproc_job_status != 'SUCCEEDED'
    action: page_oncall

  - name: data_volume_anomaly
    condition: abs(daily_records - avg_7d) / avg_7d > 0.5
    action: email_team

  - name: high_duplicate_rate
    condition: duplicate_percentage > 1.0
    action: investigate_upstream

metrics:
  - etl_duration_minutes
  - records_processed_per_hour
  - data_quality_score
  - duplicate_rate_percentage
  - late_arrival_percentage
```

### Trade-offs:
- **Hourly batch** instead of real-time: 60% cost reduction, acceptable for T+1 reporting
- **Delta Lake** over Iceberg: Better Spark performance, sacrifice multi-engine flexibility
- **BigQuery** for Gold: Higher query cost but zero-maintenance serverless scaling
- **Dedup in Silver** not Bronze: Storage efficiency over immediate consistency

### Risks & Mitigations:
1. **Risk**: Schema evolution breaks downstream
   **Mitigation**: Schema registry + backward compatibility enforcement

2. **Risk**: Late data exceeds 48-hour watermark
   **Mitigation**: Weekly reconciliation job + alerting on late data %

3. **Risk**: Campaign dimension updates cause misattribution
   **Mitigation**: SCD Type 2 with effective dates

4. **Risk**: Spark OOM on large joins
   **Mitigation**: Broadcast small dimensions, salt keys for skew

5. **Risk**: BigQuery slot exhaustion during peak
   **Mitigation**: Reserved slots + query prioritization + result caching