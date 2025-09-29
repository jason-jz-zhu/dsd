# Metrics Alerting System - Comprehensive Data Model

## 1. Conceptual Data Model

### Entity Relationship Overview

```mermaid
erDiagram
    METRIC_EVENT ||--o{ ALERT : triggers
    METRIC_EVENT }|--|| METRIC_TYPE : categorized_by
    METRIC_EVENT }|--|| SOURCE_SYSTEM : generated_by
    METRIC_EVENT }o--|| USER : associated_with
    METRIC_EVENT }|--|| TIMESTAMP : occurred_at

    ALERT ||--o{ INVESTIGATION : initiates
    ALERT }|--|| ALERT_RULE : based_on
    ALERT }o--o{ NOTIFICATION : sends

    INVESTIGATION ||--o{ FINDING : produces
    INVESTIGATION }o--|| USER : assigned_to
    INVESTIGATION ||--o{ ACTION : results_in

    USER }|--|| ORGANIZATION : belongs_to
    USER }o--|| GEOGRAPHY : located_in

    METRIC_TYPE ||--o{ THRESHOLD : has
    METRIC_TYPE ||--o{ BASELINE : maintains
```

### Core Business Entities

| Entity | Description | Key Attributes |
|--------|-------------|----------------|
| **Metric Event** | Raw metric data point | event_id, timestamp, value, source |
| **Metric Type** | Definition of a metric | name, unit, category, calculation |
| **Alert** | Generated anomaly alert | alert_id, severity, status, triggered_at |
| **Investigation** | Alert investigation record | investigation_id, findings, root_cause |
| **User** | System or human user | user_id, type, segment, attributes |
| **Source System** | Metric source | system_id, type, version, environment |

---

## 2. Logical Data Model - Star Schema

### 2.1 Fact Tables

#### **fact_metric_events** - Granular Event Data
```sql
CREATE TABLE fact_metric_events (
    -- Surrogate Key
    event_key BIGINT IDENTITY(1,1) PRIMARY KEY,

    -- Business Key
    event_id VARCHAR(64) NOT NULL UNIQUE,

    -- Dimension Keys (Foreign Keys)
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

    -- Metrics/Measures
    metric_value DECIMAL(38,10),
    metric_count BIGINT DEFAULT 1,
    duration_ms INT,

    -- Metadata
    event_timestamp TIMESTAMP NOT NULL,
    ingestion_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    processing_timestamp TIMESTAMP,

    -- Audit
    data_quality_score DECIMAL(3,2),
    is_duplicate BOOLEAN DEFAULT FALSE,
    is_late_arrival BOOLEAN DEFAULT FALSE,

    -- Flexible Attributes (JSON)
    properties JSONB,
    tags JSONB,

    -- Constraints
    CONSTRAINT fk_date FOREIGN KEY (date_key) REFERENCES dim_date(date_key),
    CONSTRAINT fk_metric_type FOREIGN KEY (metric_type_key) REFERENCES dim_metric_type(metric_type_key),
    CONSTRAINT fk_source_system FOREIGN KEY (source_system_key) REFERENCES dim_source_system(source_system_key)
)
PARTITION BY RANGE (date_key)
SUBPARTITION BY HASH (metric_type_key);

-- Indexes
CREATE INDEX idx_event_timestamp ON fact_metric_events(event_timestamp);
CREATE INDEX idx_metric_type_date ON fact_metric_events(metric_type_key, date_key);
CREATE INDEX idx_user_date ON fact_metric_events(user_key, date_key) WHERE user_key IS NOT NULL;
```

#### **fact_metrics_aggregated** - Pre-aggregated Metrics
```sql
CREATE TABLE fact_metrics_aggregated (
    -- Composite Primary Key
    date_key INT NOT NULL,
    hour_key INT NOT NULL,
    metric_type_key INT NOT NULL,
    source_system_key INT NOT NULL,
    aggregation_level VARCHAR(20) NOT NULL, -- 'GLOBAL', 'ORGANIZATION', 'USER'
    aggregation_key VARCHAR(64), -- org_id or user_id depending on level

    -- Dimension Keys
    organization_key INT,
    geography_key INT,

    -- Aggregated Metrics
    event_count BIGINT NOT NULL,
    unique_users INT,
    unique_sessions INT,

    -- Statistical Aggregates
    sum_value DECIMAL(38,10),
    min_value DECIMAL(38,10),
    max_value DECIMAL(38,10),
    avg_value DECIMAL(38,10),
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
    wow_change_pct DECIMAL(5,2),
    dod_change_pct DECIMAL(5,2),

    -- Anomaly Detection
    baseline_value DECIMAL(38,10),
    expected_lower_bound DECIMAL(38,10),
    expected_upper_bound DECIMAL(38,10),
    z_score DECIMAL(5,2),
    is_anomaly BOOLEAN DEFAULT FALSE,
    anomaly_score DECIMAL(5,2),

    -- Metadata
    aggregation_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    last_updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP,

    PRIMARY KEY (date_key, hour_key, metric_type_key, source_system_key, aggregation_level, aggregation_key)
)
PARTITION BY RANGE (date_key);

-- Covering Index for Common Queries
CREATE INDEX idx_agg_anomaly ON fact_metrics_aggregated(is_anomaly, date_key, hour_key)
WHERE is_anomaly = TRUE;
```

#### **fact_alerts** - Alert History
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
    organization_key INT,

    -- Alert Attributes
    severity VARCHAR(20) NOT NULL, -- 'CRITICAL', 'HIGH', 'MEDIUM', 'LOW'
    status VARCHAR(20) NOT NULL, -- 'NEW', 'ACKNOWLEDGED', 'INVESTIGATING', 'RESOLVED', 'FALSE_POSITIVE'
    alert_type VARCHAR(50), -- 'THRESHOLD', 'ANOMALY', 'PATTERN', 'MISSING_DATA'

    -- Metrics at Alert Time
    actual_value DECIMAL(38,10),
    expected_value DECIMAL(38,10),
    threshold_value DECIMAL(38,10),
    deviation_pct DECIMAL(10,2),

    -- Impact Metrics
    affected_users INT,
    affected_transactions INT,
    estimated_revenue_impact DECIMAL(15,2),
    business_impact_score INT,

    -- Timeline
    triggered_at TIMESTAMP NOT NULL,
    acknowledged_at TIMESTAMP,
    investigation_started_at TIMESTAMP,
    resolved_at TIMESTAMP,

    -- Resolution
    resolution_type VARCHAR(50), -- 'FIXED', 'AUTO_RESOLVED', 'FALSE_POSITIVE', 'IGNORED'
    root_cause_category VARCHAR(100),
    resolution_notes TEXT,

    -- Relationships
    parent_alert_id VARCHAR(64),
    related_incident_id VARCHAR(64),

    CONSTRAINT fk_alert_rule FOREIGN KEY (alert_rule_key) REFERENCES dim_alert_rule(alert_rule_key)
) PARTITION BY RANGE (date_key);

CREATE INDEX idx_alert_status ON fact_alerts(status, triggered_at);
CREATE INDEX idx_alert_severity ON fact_alerts(severity, triggered_at);
```

#### **fact_investigations** - Investigation Activities
```sql
CREATE TABLE fact_investigations (
    -- Keys
    investigation_key BIGINT IDENTITY(1,1) PRIMARY KEY,
    investigation_id VARCHAR(64) NOT NULL,
    alert_key BIGINT NOT NULL,

    -- Dimension Keys
    investigator_user_key BIGINT NOT NULL,
    date_key INT NOT NULL,

    -- Investigation Details
    investigation_type VARCHAR(50), -- 'MANUAL', 'AUTOMATED', 'HYBRID'

    -- Activities Performed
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

    CONSTRAINT fk_alert FOREIGN KEY (alert_key) REFERENCES fact_alerts(alert_key)
);
```

### 2.2 Dimension Tables

#### **dim_date** - Date Dimension
```sql
CREATE TABLE dim_date (
    date_key INT PRIMARY KEY,
    date_actual DATE NOT NULL UNIQUE,

    -- Date Attributes
    epoch BIGINT NOT NULL,
    day_suffix VARCHAR(4) NOT NULL,
    day_name VARCHAR(10) NOT NULL,
    day_of_week INT NOT NULL,
    day_of_month INT NOT NULL,
    day_of_quarter INT NOT NULL,
    day_of_year INT NOT NULL,

    -- Week Attributes
    week_of_month INT NOT NULL,
    week_of_year INT NOT NULL,
    week_of_year_iso CHAR(10) NOT NULL,

    -- Month Attributes
    month_actual INT NOT NULL,
    month_name VARCHAR(10) NOT NULL,
    month_name_abbreviated CHAR(3) NOT NULL,

    -- Quarter Attributes
    quarter_actual INT NOT NULL,
    quarter_name VARCHAR(10) NOT NULL,

    -- Year Attributes
    year_actual INT NOT NULL,

    -- Flags
    is_weekend BOOLEAN NOT NULL,
    is_holiday BOOLEAN NOT NULL,
    is_peak_season BOOLEAN DEFAULT FALSE,
    holiday_name VARCHAR(50),

    -- Fiscal Calendar
    fiscal_year INT,
    fiscal_quarter INT,
    fiscal_month INT,
    fiscal_week INT,

    -- Relative Dates
    days_ago INT,
    weeks_ago INT,
    months_ago INT,
    quarters_ago INT,
    years_ago INT
);
```

#### **dim_time** - Time of Day Dimension
```sql
CREATE TABLE dim_time (
    time_key INT PRIMARY KEY,
    time_actual TIME NOT NULL,

    -- Time Components
    hour_24 INT NOT NULL,
    hour_12 INT NOT NULL,
    hour_12_name VARCHAR(10) NOT NULL,
    minute INT NOT NULL,
    second INT NOT NULL,

    -- Time Periods
    am_pm VARCHAR(2) NOT NULL,
    time_period VARCHAR(20), -- 'EARLY_MORNING', 'MORNING', 'AFTERNOON', 'EVENING', 'NIGHT'
    business_hours BOOLEAN,
    peak_hours BOOLEAN,

    -- Time Buckets
    minute_15_bucket VARCHAR(10), -- '00-15', '15-30', '30-45', '45-00'
    minute_30_bucket VARCHAR(10), -- '00-30', '30-00'
    hour_bucket VARCHAR(10)
);
```

#### **dim_metric_type** - Metric Definitions
```sql
CREATE TABLE dim_metric_type (
    metric_type_key INT IDENTITY(1,1) PRIMARY KEY,
    metric_code VARCHAR(100) NOT NULL UNIQUE,

    -- Hierarchy
    metric_category VARCHAR(50) NOT NULL, -- 'BUSINESS', 'TECHNICAL', 'INFRASTRUCTURE'
    metric_subcategory VARCHAR(50),
    metric_family VARCHAR(50),

    -- Definition
    metric_name VARCHAR(200) NOT NULL,
    metric_description TEXT,
    metric_formula TEXT,
    unit_of_measure VARCHAR(50),

    -- Characteristics
    metric_type VARCHAR(30), -- 'COUNTER', 'GAUGE', 'HISTOGRAM', 'SUMMARY'
    aggregation_method VARCHAR(30), -- 'SUM', 'AVG', 'MAX', 'MIN', 'LAST'
    is_cumulative BOOLEAN DEFAULT FALSE,
    is_percentage BOOLEAN DEFAULT FALSE,

    -- Thresholds
    default_warning_threshold DECIMAL(38,10),
    default_critical_threshold DECIMAL(38,10),
    direction VARCHAR(10), -- 'HIGHER_IS_BETTER', 'LOWER_IS_BETTER', 'NEUTRAL'

    -- Business Context
    business_impact VARCHAR(20), -- 'CRITICAL', 'HIGH', 'MEDIUM', 'LOW'
    sla_target DECIMAL(38,10),
    cost_per_unit DECIMAL(15,2),

    -- Metadata
    owner_team VARCHAR(100),
    documentation_url VARCHAR(500),
    created_date DATE NOT NULL,
    modified_date DATE,
    is_active BOOLEAN DEFAULT TRUE,
    is_deprecated BOOLEAN DEFAULT FALSE,

    -- Data Quality
    expected_min_value DECIMAL(38,10),
    expected_max_value DECIMAL(38,10),
    null_allowed BOOLEAN DEFAULT FALSE
);
```

#### **dim_source_system** - Source Applications
```sql
CREATE TABLE dim_source_system (
    source_system_key INT IDENTITY(1,1) PRIMARY KEY,
    system_code VARCHAR(50) NOT NULL UNIQUE,

    -- System Information
    system_name VARCHAR(200) NOT NULL,
    system_type VARCHAR(50), -- 'APPLICATION', 'DATABASE', 'API', 'IOT_DEVICE'
    system_category VARCHAR(50), -- 'FRONTEND', 'BACKEND', 'INFRASTRUCTURE', 'THIRD_PARTY'

    -- Version Info
    system_version VARCHAR(50),
    deployment_type VARCHAR(30), -- 'CLOUD', 'ON_PREMISE', 'HYBRID'
    environment VARCHAR(20), -- 'PRODUCTION', 'STAGING', 'DEVELOPMENT'

    -- Location
    datacenter VARCHAR(50),
    region VARCHAR(50),
    availability_zone VARCHAR(50),

    -- Technical Details
    technology_stack VARCHAR(200),
    api_endpoint VARCHAR(500),
    authentication_method VARCHAR(50),

    -- Ownership
    owner_team VARCHAR(100),
    tech_contact_email VARCHAR(200),
    business_contact_email VARCHAR(200),

    -- Status
    is_active BOOLEAN DEFAULT TRUE,
    decommission_date DATE,

    -- SLA
    expected_uptime_pct DECIMAL(5,2),
    data_retention_days INT,
    data_latency_sla_seconds INT
);
```

#### **dim_user** - User Dimension (SCD Type 2)
```sql
CREATE TABLE dim_user (
    -- Surrogate Key
    user_key BIGINT IDENTITY(1,1) PRIMARY KEY,

    -- Natural Key
    user_id VARCHAR(64) NOT NULL,

    -- User Attributes
    username VARCHAR(100),
    email VARCHAR(200),
    full_name VARCHAR(200),

    -- Classification
    user_type VARCHAR(30), -- 'INTERNAL', 'EXTERNAL', 'SYSTEM', 'BOT'
    user_segment VARCHAR(50), -- 'POWER', 'REGULAR', 'CASUAL', 'NEW'
    user_cohort VARCHAR(50),

    -- Account Info
    account_created_date DATE,
    account_status VARCHAR(20), -- 'ACTIVE', 'INACTIVE', 'SUSPENDED', 'DELETED'
    subscription_tier VARCHAR(30), -- 'FREE', 'BASIC', 'PREMIUM', 'ENTERPRISE'
    subscription_start_date DATE,

    -- Behavior Metrics
    lifetime_value DECIMAL(15,2),
    total_sessions INT,
    total_actions INT,
    avg_session_duration_seconds INT,
    last_active_date DATE,

    -- Organization
    organization_key INT,
    department VARCHAR(100),
    role VARCHAR(100),

    -- Demographics
    country_code VARCHAR(2),
    state_province VARCHAR(100),
    city VARCHAR(100),
    timezone VARCHAR(50),
    preferred_language VARCHAR(10),

    -- SCD Type 2 Columns
    valid_from TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    valid_to TIMESTAMP DEFAULT '9999-12-31 23:59:59',
    is_current BOOLEAN DEFAULT TRUE,
    version_number INT DEFAULT 1,

    -- Audit
    created_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT uk_user_current UNIQUE (user_id, is_current)
);

-- Index for current records lookup
CREATE INDEX idx_user_current ON dim_user(user_id, is_current) WHERE is_current = TRUE;
```

#### **dim_organization** - Organizational Hierarchy
```sql
CREATE TABLE dim_organization (
    organization_key INT IDENTITY(1,1) PRIMARY KEY,
    organization_id VARCHAR(64) NOT NULL UNIQUE,

    -- Organization Info
    organization_name VARCHAR(200) NOT NULL,
    organization_type VARCHAR(50), -- 'ENTERPRISE', 'SMB', 'STARTUP', 'NON_PROFIT'
    industry VARCHAR(100),
    industry_segment VARCHAR(100),

    -- Size Metrics
    employee_count_range VARCHAR(50),
    annual_revenue_range VARCHAR(50),

    -- Account Info
    account_tier VARCHAR(30),
    contract_value DECIMAL(15,2),
    renewal_date DATE,

    -- Hierarchy
    parent_organization_id VARCHAR(64),
    is_parent BOOLEAN DEFAULT FALSE,
    hierarchy_level INT,

    -- Geographic Info
    headquarters_country VARCHAR(100),
    headquarters_city VARCHAR(100),
    operating_regions JSONB,

    -- Status
    account_status VARCHAR(20),
    is_active BOOLEAN DEFAULT TRUE,
    created_date DATE,
    churned_date DATE
);
```

#### **dim_alert_rule** - Alert Configuration
```sql
CREATE TABLE dim_alert_rule (
    alert_rule_key INT IDENTITY(1,1) PRIMARY KEY,
    rule_id VARCHAR(64) NOT NULL UNIQUE,

    -- Rule Definition
    rule_name VARCHAR(200) NOT NULL,
    rule_description TEXT,
    rule_type VARCHAR(50), -- 'THRESHOLD', 'ANOMALY', 'PATTERN', 'COMPOSITE'

    -- Configuration
    metric_type_key INT NOT NULL,
    condition_expression TEXT NOT NULL,
    threshold_value DECIMAL(38,10),
    threshold_operator VARCHAR(10), -- '>', '<', '>=', '<=', '==', '!='

    -- Time Windows
    evaluation_window_minutes INT,
    evaluation_frequency_minutes INT,
    minimum_duration_minutes INT,

    -- Severity
    severity_level VARCHAR(20),
    escalation_policy VARCHAR(100),

    -- Notification
    notification_channels JSONB,
    notification_template TEXT,
    suppression_window_minutes INT,

    -- Metadata
    created_by VARCHAR(100),
    created_date DATE NOT NULL,
    modified_date DATE,
    is_active BOOLEAN DEFAULT TRUE,
    is_test_mode BOOLEAN DEFAULT FALSE,

    -- Performance
    avg_evaluation_time_ms INT,
    false_positive_rate DECIMAL(5,2),

    CONSTRAINT fk_metric_type_rule FOREIGN KEY (metric_type_key) REFERENCES dim_metric_type(metric_type_key)
);
```

---

## 3. Physical Data Model Optimizations

### 3.1 Partitioning Strategy

```sql
-- Range partitioning for fact_metric_events by month
CREATE TABLE fact_metric_events_2024_01 PARTITION OF fact_metric_events
FOR VALUES FROM ('2024-01-01') TO ('2024-02-01');

CREATE TABLE fact_metric_events_2024_02 PARTITION OF fact_metric_events
FOR VALUES FROM ('2024-02-01') TO ('2024-03-01');

-- Sub-partitioning by metric_type for high-volume metrics
CREATE TABLE fact_metric_events_2024_01_api PARTITION OF fact_metric_events_2024_01
FOR VALUES IN (1, 2, 3); -- API metric types

CREATE TABLE fact_metric_events_2024_01_app PARTITION OF fact_metric_events_2024_01
FOR VALUES IN (4, 5, 6); -- Application metric types
```

### 3.2 Compression Strategy

```sql
-- Column-level compression for fact tables
ALTER TABLE fact_metric_events ALTER COLUMN properties SET COMPRESSION lz4;
ALTER TABLE fact_metric_events ALTER COLUMN tags SET COMPRESSION lz4;

-- Table-level compression for historical partitions
ALTER TABLE fact_metric_events_2023_01 SET (compression = zstd);
```

### 3.3 Indexing Strategy

```sql
-- Bitmap indexes for low-cardinality columns
CREATE INDEX idx_fact_events_severity_bitmap ON fact_alerts USING bitmap (severity);
CREATE INDEX idx_fact_events_status_bitmap ON fact_alerts USING bitmap (status);

-- Partial indexes for common filters
CREATE INDEX idx_active_alerts ON fact_alerts (triggered_at DESC)
WHERE status IN ('NEW', 'ACKNOWLEDGED', 'INVESTIGATING');

-- Covering indexes for aggregation queries
CREATE INDEX idx_metric_agg_covering ON fact_metrics_aggregated
(date_key, metric_type_key)
INCLUDE (sum_value, avg_value, event_count);

-- Hash indexes for exact lookups
CREATE INDEX idx_event_id_hash ON fact_metric_events USING hash (event_id);
```

### 3.4 Materialized Views

```sql
-- Daily summary materialized view
CREATE MATERIALIZED VIEW mv_daily_metrics_summary AS
SELECT
    d.date_actual,
    mt.metric_category,
    mt.metric_name,
    COUNT(*) as total_events,
    COUNT(DISTINCT f.user_key) as unique_users,
    AVG(f.metric_value) as avg_value,
    PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY f.metric_value) as median_value,
    PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY f.metric_value) as p95_value
FROM fact_metric_events f
JOIN dim_date d ON f.date_key = d.date_key
JOIN dim_metric_type mt ON f.metric_type_key = mt.metric_type_key
WHERE d.date_actual >= CURRENT_DATE - INTERVAL '30 days'
GROUP BY d.date_actual, mt.metric_category, mt.metric_name
WITH DATA;

-- Refresh strategy
REFRESH MATERIALIZED VIEW CONCURRENTLY mv_daily_metrics_summary;
```

---

## 4. Data Modeling Best Practices

### 4.1 Slowly Changing Dimensions (SCD)

```sql
-- SCD Type 2 Implementation for User Dimension
CREATE OR REPLACE FUNCTION update_user_scd2()
RETURNS TRIGGER AS $$
BEGIN
    -- Close the current record
    UPDATE dim_user
    SET valid_to = CURRENT_TIMESTAMP,
        is_current = FALSE
    WHERE user_id = NEW.user_id
      AND is_current = TRUE;

    -- Insert new record
    NEW.valid_from := CURRENT_TIMESTAMP;
    NEW.valid_to := '9999-12-31 23:59:59';
    NEW.is_current := TRUE;
    NEW.version_number := (
        SELECT COALESCE(MAX(version_number), 0) + 1
        FROM dim_user
        WHERE user_id = NEW.user_id
    );

    RETURN NEW;
END;
$$ LANGUAGE plpgsql;
```

### 4.2 Surrogate Keys Strategy

```sql
-- Surrogate key generation for high-volume tables
CREATE SEQUENCE metric_event_seq
    START WITH 1
    INCREMENT BY 1000
    CACHE 100;

-- Use sequence ranges for parallel loading
-- Loader 1: 1-1000, Loader 2: 1001-2000, etc.
```

### 4.3 Data Types Best Practices

| Use Case | Recommended Type | Reasoning |
|----------|------------------|-----------|
| IDs/Keys | BIGINT | Supports 9.2 quintillion values |
| Metrics | DECIMAL(38,10) | Precision without float errors |
| Percentages | DECIMAL(5,2) | -999.99 to 999.99 |
| Timestamps | TIMESTAMP WITH TIME ZONE | Timezone awareness |
| Flags | BOOLEAN | Storage efficient |
| JSON Data | JSONB | Binary format, indexable |
| Short Text | VARCHAR(n) | Variable length, bounded |
| Long Text | TEXT | Unbounded text |

---

## 5. Query Patterns & Access Paths

### 5.1 Time-Series Queries

```sql
-- Optimized time-series query with window functions
WITH time_series AS (
    SELECT
        date_key,
        hour_key,
        metric_type_key,
        avg_value,
        LAG(avg_value, 1) OVER (PARTITION BY metric_type_key ORDER BY date_key, hour_key) as prev_value,
        LAG(avg_value, 24) OVER (PARTITION BY metric_type_key ORDER BY date_key, hour_key) as prev_day_value
    FROM fact_metrics_aggregated
    WHERE date_key >= 20240101
      AND metric_type_key = 100
)
SELECT
    *,
    (avg_value - prev_value) / NULLIF(prev_value, 0) * 100 as hour_over_hour_pct,
    (avg_value - prev_day_value) / NULLIF(prev_day_value, 0) * 100 as day_over_day_pct
FROM time_series;
```

### 5.2 Drill-Down Pattern

```sql
-- Hierarchical drill-down from organization to user level
WITH org_metrics AS (
    SELECT
        o.organization_name,
        SUM(f.metric_value) as org_total
    FROM fact_metric_events f
    JOIN dim_user u ON f.user_key = u.user_key
    JOIN dim_organization o ON u.organization_key = o.organization_key
    WHERE f.date_key = 20240115
    GROUP BY o.organization_name
),
user_metrics AS (
    SELECT
        o.organization_name,
        u.username,
        SUM(f.metric_value) as user_total
    FROM fact_metric_events f
    JOIN dim_user u ON f.user_key = u.user_key
    JOIN dim_organization o ON u.organization_key = o.organization_key
    WHERE f.date_key = 20240115
      AND o.organization_name = 'Target_Org'
    GROUP BY o.organization_name, u.username
)
SELECT * FROM user_metrics ORDER BY user_total DESC;
```

### 5.3 Anomaly Detection Pattern

```sql
-- Find anomalies using statistical methods
WITH baseline AS (
    SELECT
        metric_type_key,
        AVG(avg_value) as baseline_avg,
        STDDEV(avg_value) as baseline_stddev
    FROM fact_metrics_aggregated
    WHERE date_key BETWEEN 20240101 AND 20240107
    GROUP BY metric_type_key
),
current_metrics AS (
    SELECT
        metric_type_key,
        date_key,
        hour_key,
        avg_value
    FROM fact_metrics_aggregated
    WHERE date_key = 20240115
)
SELECT
    c.*,
    b.baseline_avg,
    b.baseline_stddev,
    (c.avg_value - b.baseline_avg) / NULLIF(b.baseline_stddev, 0) as z_score,
    CASE
        WHEN ABS((c.avg_value - b.baseline_avg) / NULLIF(b.baseline_stddev, 0)) > 3 THEN 'ANOMALY'
        ELSE 'NORMAL'
    END as status
FROM current_metrics c
JOIN baseline b ON c.metric_type_key = b.metric_type_key
WHERE ABS((c.avg_value - b.baseline_avg) / NULLIF(b.baseline_stddev, 0)) > 2;
```

---

## 6. Performance Considerations

### 6.1 Statistics and Vacuum Strategy

```sql
-- Update table statistics
ANALYZE fact_metric_events;
ANALYZE fact_metrics_aggregated;

-- Vacuum to reclaim space
VACUUM (ANALYZE, VERBOSE) fact_metric_events;

-- Automatic vacuum configuration
ALTER TABLE fact_metric_events SET (autovacuum_vacuum_scale_factor = 0.01);
ALTER TABLE fact_metric_events SET (autovacuum_analyze_scale_factor = 0.005);
```

### 6.2 Query Optimization Hints

```sql
-- Force specific join order for complex queries
SET join_collapse_limit = 1;

-- Use parallel query execution
SET max_parallel_workers_per_gather = 4;
SET parallel_setup_cost = 10;

-- Memory settings for aggregations
SET work_mem = '256MB';
SET maintenance_work_mem = '1GB';
```

---

## Summary

This comprehensive data model provides:

1. **Scalability**: Partitioning and indexing strategies for billions of events
2. **Performance**: Pre-aggregated tables and materialized views for sub-second queries
3. **Flexibility**: JSONB columns for schema evolution without DDL changes
4. **History Tracking**: SCD Type 2 for user dimension changes
5. **Anomaly Detection**: Built-in statistical calculations in aggregated tables
6. **Investigation Support**: Dedicated fact tables for alerts and investigations

The model supports both real-time streaming (fact_metric_events) and batch analytical workloads (fact_metrics_aggregated), enabling comprehensive metrics monitoring and root cause analysis.