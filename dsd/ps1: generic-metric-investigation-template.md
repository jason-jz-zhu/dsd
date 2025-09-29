# Universal Metric Investigation Template

## Overview
This is a comprehensive template for investigating any metric movement (increase/decrease) in a data-driven product organization. Replace placeholder values in `{brackets}` with your specific metrics and table names.

---

## Phase 1: Initial Hypotheses Formation

### External Factors
- **Seasonality/Calendar Effects**
  - Holidays (national, religious, school breaks)
  - Day of week patterns (weekday vs weekend)
  - Month-end/quarter-end/year-end effects
  - Time zone differences for global products
  - Daylight saving time changes

- **Economic & Market Conditions**
  - Economic indicators (recession, inflation, unemployment)
  - Currency exchange rate fluctuations
  - Stock market movements affecting B2B buyers
  - Industry-specific trends
  - Budget cycle timing (fiscal year planning)

- **Competitive Landscape**
  - New competitor entry/exit
  - Competitor pricing changes
  - Competitor feature launches
  - Competitor outages driving traffic
  - Market consolidation/acquisitions

- **Regulatory & Compliance**
  - New regulations (GDPR, CCPA, etc.)
  - Payment processing rule changes
  - Industry compliance requirements
  - Geographic restrictions/sanctions

- **External Events**
  - Major news events
  - Natural disasters
  - Pandemic/health crises
  - Social media viral events
  - Partnership announcements

### Product Changes
- **UI/UX Modifications**
  - Button placement/color/size changes
  - Navigation restructuring
  - Form field additions/removals
  - Copy/messaging updates
  - Visual design refresh
  - Mobile responsive changes

- **Feature Changes**
  - New feature launches
  - Feature deprecations/sunsets
  - Feature flag modifications
  - Default setting changes
  - Permission/access control updates
  - Workflow modifications

- **Onboarding & Activation**
  - Sign-up flow changes
  - Verification requirements
  - Tutorial/guide updates
  - First-time user experience changes
  - Trial period modifications

- **Pricing & Packaging**
  - Price increases/decreases
  - Plan structure changes
  - Feature gating modifications
  - Discount/promotion changes
  - Payment method additions/removals

- **Algorithm & Logic**
  - Recommendation algorithm changes
  - Search ranking updates
  - Matching/routing logic changes
  - Threshold/limit adjustments
  - Cache TTL modifications

### Technical Issues
- **Infrastructure Problems**
  - Server outages/degradation
  - Database performance issues
  - CDN failures
  - DNS problems
  - SSL certificate issues

- **Data Pipeline Issues**
  - ETL job failures
  - Data duplication
  - Missing data/gaps
  - Schema changes
  - Time zone handling bugs

- **Application Bugs**
  - Frontend JavaScript errors
  - Backend API failures
  - Mobile app crashes
  - Memory leaks
  - Race conditions

- **Third-party Services**
  - Payment processor issues
  - Authentication provider problems
  - Analytics tracking failures
  - Email service disruptions
  - Cloud service outages

- **Performance Issues**
  - Page load time increases
  - API latency spikes
  - Database query timeouts
  - Mobile app responsiveness
  - Batch job delays

### User Behavior Shifts
- **Natural Evolution**
  - User learning/maturation
  - Feature adoption curves
  - Seasonal usage patterns
  - Cohort aging effects
  - Network effects

- **Workflow Changes**
  - Process improvements/optimization
  - Team structure changes
  - Remote work adaptations
  - Tool consolidation
  - Integration adoption

- **Market Dynamics**
  - Customer churn patterns
  - Competitive switching
  - Market saturation
  - Category maturity
  - Budget reallocation

---

## Phase 2: SQL Investigation

### Step 1: Validate Metric Calculation

```sql
-- Core metric validation with comprehensive statistics
WITH metric_validation AS (
  SELECT
    DATE_TRUNC('{time_unit}', {timestamp_col}) as period, -- hour/day/week

    -- Volume metrics
    COUNT(*) as event_count,
    COUNT(DISTINCT {user_id_col}) as unique_users,
    COUNT(DISTINCT {session_id_col}) as unique_sessions,
    COUNT(DISTINCT {workspace_id_col}) as unique_workspaces,

    -- Central tendency
    AVG({metric_col}) as avg_metric,
    PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY {metric_col}) as median_metric,
    MODE() WITHIN GROUP (ORDER BY {metric_col}) as mode_metric,

    -- Dispersion
    STDDEV({metric_col}) as stddev_metric,
    VAR_POP({metric_col}) as variance_metric,
    PERCENTILE_CONT(0.25) WITHIN GROUP (ORDER BY {metric_col}) as p25,
    PERCENTILE_CONT(0.75) WITHIN GROUP (ORDER BY {metric_col}) as p75,
    PERCENTILE_CONT(0.90) WITHIN GROUP (ORDER BY {metric_col}) as p90,
    PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY {metric_col}) as p95,
    PERCENTILE_CONT(0.99) WITHIN GROUP (ORDER BY {metric_col}) as p99,
    MAX({metric_col}) - MIN({metric_col}) as range_metric,

    -- User behavior
    COUNT(*) * 1.0 / NULLIF(COUNT(DISTINCT {user_id_col}), 0) as events_per_user,
    COUNT(*) * 1.0 / NULLIF(COUNT(DISTINCT {session_id_col}), 0) as events_per_session,
    COUNT(DISTINCT {user_id_col}) * 1.0 / NULLIF(COUNT(DISTINCT {workspace_id_col}), 0) as users_per_workspace

  FROM {fact_table}
  WHERE {timestamp_col} >= CURRENT_DATE - INTERVAL '{lookback_period}' -- 30 days
    AND {timestamp_col} < CURRENT_DATE
  GROUP BY 1
),
change_detection AS (
  SELECT
    period,
    event_count,
    unique_users,
    avg_metric,
    median_metric,

    -- Lag comparisons
    LAG(event_count, 1) OVER (ORDER BY period) as prev_period,
    LAG(event_count, 7) OVER (ORDER BY period) as week_ago,
    LAG(event_count, 30) OVER (ORDER BY period) as month_ago,

    -- Percentage changes
    ROUND((event_count - LAG(event_count, 1) OVER (ORDER BY period))::NUMERIC /
          NULLIF(LAG(event_count, 1) OVER (ORDER BY period), 0) * 100, 2) as dod_change,
    ROUND((event_count - LAG(event_count, 7) OVER (ORDER BY period))::NUMERIC /
          NULLIF(LAG(event_count, 7) OVER (ORDER BY period), 0) * 100, 2) as wow_change,
    ROUND((event_count - LAG(event_count, 30) OVER (ORDER BY period))::NUMERIC /
          NULLIF(LAG(event_count, 30) OVER (ORDER BY period), 0) * 100, 2) as mom_change,

    -- Statistical anomaly detection
    AVG(event_count) OVER (ORDER BY period ROWS BETWEEN 7 PRECEDING AND 1 PRECEDING) as rolling_avg,
    STDDEV(event_count) OVER (ORDER BY period ROWS BETWEEN 7 PRECEDING AND 1 PRECEDING) as rolling_stddev

  FROM metric_validation
),
anomaly_detection AS (
  SELECT
    *,
    ROUND((event_count - rolling_avg) / NULLIF(rolling_stddev, 0), 2) as z_score,
    CASE
      WHEN ABS((event_count - rolling_avg) / NULLIF(rolling_stddev, 0)) > 3 THEN 'Extreme Anomaly'
      WHEN ABS((event_count - rolling_avg) / NULLIF(rolling_stddev, 0)) > 2 THEN 'Moderate Anomaly'
      WHEN ABS((event_count - rolling_avg) / NULLIF(rolling_stddev, 0)) > 1 THEN 'Mild Anomaly'
      ELSE 'Normal'
    END as anomaly_severity
  FROM change_detection
)
SELECT * FROM anomaly_detection
WHERE period >= CURRENT_DATE - INTERVAL '14 days'
ORDER BY period DESC;
```

### Step 2: Segment Analysis

```sql
-- Multi-dimensional breakdown to isolate problem areas
WITH segment_breakdown AS (
  SELECT
    DATE_TRUNC('{time_unit}', f.{timestamp_col}) as period,

    -- Product dimensions
    COALESCE(f.{product_col}, 'Unknown') as product,
    COALESCE(f.{feature_area_col}, 'Unknown') as feature_area,
    COALESCE(f.{page_col}, 'Unknown') as page,

    -- User dimensions
    COALESCE(u.{user_tier_col}, 'Unknown') as user_tier,
    COALESCE(u.{user_segment_col}, 'Unknown') as user_segment,
    CASE
      WHEN u.{created_at_col} >= CURRENT_DATE - INTERVAL '7 days' THEN '0-7 days'
      WHEN u.{created_at_col} >= CURRENT_DATE - INTERVAL '30 days' THEN '8-30 days'
      WHEN u.{created_at_col} >= CURRENT_DATE - INTERVAL '90 days' THEN '31-90 days'
      ELSE '90+ days'
    END as user_age_bucket,

    -- Technical dimensions
    COALESCE(f.{device_type_col}, 'Unknown') as device_type,
    COALESCE(f.{platform_col}, 'Unknown') as platform,
    COALESCE(f.{app_version_col}, 'Unknown') as app_version,
    COALESCE(f.{browser_col}, 'Unknown') as browser,

    -- Geographic dimensions
    COALESCE(u.{country_col}, 'Unknown') as country,
    COALESCE(u.{region_col}, 'Unknown') as region,
    COALESCE(u.{timezone_col}, 'Unknown') as timezone,

    -- Business dimensions
    COALESCE(w.{industry_col}, 'Unknown') as industry,
    COALESCE(w.{company_size_col}, 'Unknown') as company_size,
    COALESCE(u.{acquisition_channel_col}, 'Unknown') as acquisition_channel,

    -- Experimental dimensions
    COALESCE(f.{experiment_id_col}, 'control') as experiment_variant,
    COALESCE(f.{feature_flag_col}, 'default') as feature_flag_state,

    -- Metrics
    COUNT(*) as events,
    COUNT(DISTINCT f.{user_id_col}) as users,
    COUNT(DISTINCT f.{session_id_col}) as sessions,
    SUM(f.{metric_col}) as total_metric,
    AVG(f.{metric_col}) as avg_metric,
    SUM(f.{revenue_col}) as revenue_impact,
    PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY f.{metric_col}) as median_metric

  FROM {fact_table} f
  LEFT JOIN {dim_user_table} u ON f.{user_id_col} = u.{user_id_col}
  LEFT JOIN {dim_workspace_table} w ON f.{workspace_id_col} = w.{workspace_id_col}
  WHERE f.{timestamp_col} >= CURRENT_DATE - INTERVAL '{lookback_period}'
  GROUP BY 1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19
),
segment_comparison AS (
  SELECT
    *,
    -- Calculate period-over-period changes
    LAG(events) OVER (PARTITION BY product, user_tier, device_type ORDER BY period) as prev_events,
    ROUND((events - LAG(events) OVER (PARTITION BY product, user_tier, device_type ORDER BY period))::NUMERIC /
          NULLIF(LAG(events) OVER (PARTITION BY product, user_tier, device_type ORDER BY period), 0) * 100, 2) as segment_change,

    -- Calculate share of total
    ROUND(events * 100.0 / SUM(events) OVER (PARTITION BY period), 2) as pct_of_period_total,
    ROUND(revenue_impact * 100.0 / NULLIF(SUM(revenue_impact) OVER (PARTITION BY period), 0), 2) as pct_of_period_revenue

  FROM segment_breakdown
),
ranked_segments AS (
  SELECT
    *,
    ROW_NUMBER() OVER (PARTITION BY period ORDER BY ABS(segment_change) DESC) as change_rank,
    ROW_NUMBER() OVER (PARTITION BY period ORDER BY revenue_impact DESC) as revenue_rank
  FROM segment_comparison
  WHERE period >= CURRENT_DATE - INTERVAL '7 days'
)
SELECT * FROM ranked_segments
WHERE (change_rank <= 10 OR revenue_rank <= 10)
  AND events >= 100  -- Filter out noise from small segments
ORDER BY period DESC, ABS(segment_change) DESC;
```

### Step 3: Funnel Analysis (if applicable)

```sql
-- Conversion funnel breakdown
WITH funnel_events AS (
  SELECT
    DATE_TRUNC('day', {timestamp_col}) as date,
    {user_id_col},
    {session_id_col},
    MAX(CASE WHEN {event_type_col} = '{step1_event}' THEN 1 ELSE 0 END) as step1,
    MAX(CASE WHEN {event_type_col} = '{step2_event}' THEN 1 ELSE 0 END) as step2,
    MAX(CASE WHEN {event_type_col} = '{step3_event}' THEN 1 ELSE 0 END) as step3,
    MAX(CASE WHEN {event_type_col} = '{step4_event}' THEN 1 ELSE 0 END) as step4,
    MAX(CASE WHEN {event_type_col} = '{step5_event}' THEN 1 ELSE 0 END) as step5
  FROM {fact_table}
  WHERE {timestamp_col} >= CURRENT_DATE - INTERVAL '30 days'
  GROUP BY 1,2,3
),
funnel_metrics AS (
  SELECT
    date,
    COUNT(DISTINCT CASE WHEN step1 = 1 THEN {user_id_col} END) as users_step1,
    COUNT(DISTINCT CASE WHEN step1 = 1 AND step2 = 1 THEN {user_id_col} END) as users_step2,
    COUNT(DISTINCT CASE WHEN step1 = 1 AND step2 = 1 AND step3 = 1 THEN {user_id_col} END) as users_step3,
    COUNT(DISTINCT CASE WHEN step1 = 1 AND step2 = 1 AND step3 = 1 AND step4 = 1 THEN {user_id_col} END) as users_step4,
    COUNT(DISTINCT CASE WHEN step1 = 1 AND step2 = 1 AND step3 = 1 AND step4 = 1 AND step5 = 1 THEN {user_id_col} END) as users_step5
  FROM funnel_events
  GROUP BY 1
)
SELECT
  date,
  users_step1,
  users_step2,
  users_step3,
  users_step4,
  users_step5,
  ROUND(100.0 * users_step2 / NULLIF(users_step1, 0), 2) as step1_to_step2_rate,
  ROUND(100.0 * users_step3 / NULLIF(users_step2, 0), 2) as step2_to_step3_rate,
  ROUND(100.0 * users_step4 / NULLIF(users_step3, 0), 2) as step3_to_step4_rate,
  ROUND(100.0 * users_step5 / NULLIF(users_step4, 0), 2) as step4_to_step5_rate,
  ROUND(100.0 * users_step5 / NULLIF(users_step1, 0), 2) as overall_conversion_rate
FROM funnel_metrics
ORDER BY date DESC;
```

---

## Phase 3: Data Quality Checks

### Comprehensive Data Validation

```sql
-- Data quality and integrity checks
WITH data_freshness AS (
  -- Check 1: How recent is the data?
  SELECT
    'data_freshness' as check_type,
    MAX({timestamp_col}) as last_event_time,
    CURRENT_TIMESTAMP as current_time,
    EXTRACT(EPOCH FROM (CURRENT_TIMESTAMP - MAX({timestamp_col})))/3600 as hours_behind,
    CASE
      WHEN EXTRACT(EPOCH FROM (CURRENT_TIMESTAMP - MAX({timestamp_col})))/3600 > 24 THEN 'CRITICAL'
      WHEN EXTRACT(EPOCH FROM (CURRENT_TIMESTAMP - MAX({timestamp_col})))/3600 > 6 THEN 'WARNING'
      ELSE 'OK'
    END as status
  FROM {fact_table}
),
duplicate_check AS (
  -- Check 2: Duplicate events
  SELECT
    'duplicate_events' as check_type,
    COUNT(*) as total_events,
    COUNT(DISTINCT {event_id_col}) as unique_events,
    COUNT(*) - COUNT(DISTINCT {event_id_col}) as duplicate_count,
    ROUND((COUNT(*) - COUNT(DISTINCT {event_id_col})) * 100.0 / COUNT(*), 2) as duplicate_pct,
    CASE
      WHEN (COUNT(*) - COUNT(DISTINCT {event_id_col})) * 100.0 / COUNT(*) > 5 THEN 'CRITICAL'
      WHEN (COUNT(*) - COUNT(DISTINCT {event_id_col})) * 100.0 / COUNT(*) > 1 THEN 'WARNING'
      ELSE 'OK'
    END as status
  FROM {fact_table}
  WHERE {timestamp_col} >= CURRENT_DATE - INTERVAL '24 hours'
),
null_check AS (
  -- Check 3: NULL values in critical fields
  SELECT
    'null_values' as check_type,
    COUNT(*) as total_rows,
    SUM(CASE WHEN {user_id_col} IS NULL THEN 1 ELSE 0 END) as null_user_ids,
    SUM(CASE WHEN {timestamp_col} IS NULL THEN 1 ELSE 0 END) as null_timestamps,
    SUM(CASE WHEN {metric_col} IS NULL THEN 1 ELSE 0 END) as null_metrics,
    SUM(CASE WHEN {event_type_col} IS NULL THEN 1 ELSE 0 END) as null_event_types,
    CASE
      WHEN SUM(CASE WHEN {user_id_col} IS NULL OR {timestamp_col} IS NULL THEN 1 ELSE 0 END) > 0 THEN 'CRITICAL'
      WHEN SUM(CASE WHEN {metric_col} IS NULL THEN 1 ELSE 0 END) * 100.0 / COUNT(*) > 10 THEN 'WARNING'
      ELSE 'OK'
    END as status
  FROM {fact_table}
  WHERE {timestamp_col} >= CURRENT_DATE - INTERVAL '24 hours'
),
volume_anomaly AS (
  -- Check 4: Volume anomalies
  WITH daily_volumes AS (
    SELECT
      DATE({timestamp_col}) as date,
      COUNT(*) as daily_events,
      COUNT(DISTINCT {user_id_col}) as daily_users
    FROM {fact_table}
    WHERE {timestamp_col} >= CURRENT_DATE - INTERVAL '30 days'
    GROUP BY 1
  ),
  volume_stats AS (
    SELECT
      AVG(daily_events) as avg_daily_events,
      STDDEV(daily_events) as stddev_daily_events,
      MAX(daily_events) as max_daily_events,
      MIN(daily_events) as min_daily_events
    FROM daily_volumes
    WHERE date < CURRENT_DATE
  )
  SELECT
    'volume_anomaly' as check_type,
    d.daily_events as today_events,
    s.avg_daily_events as historical_avg,
    ROUND((d.daily_events - s.avg_daily_events) / NULLIF(s.stddev_daily_events, 0), 2) as z_score,
    CASE
      WHEN ABS((d.daily_events - s.avg_daily_events) / NULLIF(s.stddev_daily_events, 0)) > 3 THEN 'CRITICAL'
      WHEN ABS((d.daily_events - s.avg_daily_events) / NULLIF(s.stddev_daily_events, 0)) > 2 THEN 'WARNING'
      ELSE 'OK'
    END as status
  FROM daily_volumes d
  CROSS JOIN volume_stats s
  WHERE d.date = CURRENT_DATE - INTERVAL '1 day'
),
schema_drift AS (
  -- Check 5: Schema consistency
  SELECT
    'schema_consistency' as check_type,
    COUNT(DISTINCT {event_type_col}) as unique_event_types,
    COUNT(DISTINCT {device_type_col}) as unique_devices,
    COUNT(DISTINCT {platform_col}) as unique_platforms,
    COUNT(DISTINCT {country_col}) as unique_countries,
    COUNT(DISTINCT {currency_col}) as unique_currencies,
    'CHECK_MANUALLY' as status
  FROM {fact_table}
  WHERE {timestamp_col} >= CURRENT_DATE - INTERVAL '7 days'
)
-- Combine all checks
SELECT * FROM data_freshness
UNION ALL
SELECT check_type, total_events::text, unique_events::text, duplicate_count::text, duplicate_pct::text, status FROM duplicate_check
UNION ALL
SELECT check_type, total_rows::text, null_user_ids::text, null_timestamps::text, null_metrics::text, status FROM null_check
UNION ALL
SELECT check_type, today_events::text, historical_avg::text, z_score::text, '', status FROM volume_anomaly
UNION ALL
SELECT check_type, unique_event_types::text, unique_devices::text, unique_platforms::text, unique_countries::text, status FROM schema_drift;
```

### Pipeline Health Check

```sql
-- Check data pipeline processing health
WITH pipeline_monitoring AS (
  SELECT
    DATE_TRUNC('hour', {ingestion_timestamp_col}) as ingestion_hour,
    DATE_TRUNC('hour', {event_timestamp_col}) as event_hour,
    COUNT(*) as events_processed,
    AVG(EXTRACT(EPOCH FROM ({ingestion_timestamp_col} - {event_timestamp_col}))) as avg_lag_seconds,
    MAX(EXTRACT(EPOCH FROM ({ingestion_timestamp_col} - {event_timestamp_col}))) as max_lag_seconds,
    MIN(EXTRACT(EPOCH FROM ({ingestion_timestamp_col} - {event_timestamp_col}))) as min_lag_seconds,
    PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM ({ingestion_timestamp_col} - {event_timestamp_col}))) as median_lag_seconds,
    PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM ({ingestion_timestamp_col} - {event_timestamp_col}))) as p95_lag_seconds
  FROM {fact_table_raw}
  WHERE {ingestion_timestamp_col} >= CURRENT_DATE - INTERVAL '24 hours'
  GROUP BY 1, 2
)
SELECT
  *,
  CASE
    WHEN max_lag_seconds > 3600 THEN 'High Latency Alert'
    WHEN avg_lag_seconds > 300 THEN 'Moderate Latency Warning'
    ELSE 'Normal'
  END as latency_status
FROM pipeline_monitoring
ORDER BY ingestion_hour DESC;
```

---

## Phase 4: Root Cause Analysis

### Timeline Correlation

```sql
-- Map metric changes to system events
WITH system_timeline AS (
  -- Deployments
  SELECT
    deployment_time as event_time,
    'deployment' as event_category,
    CONCAT('Deploy: ', service_name, ' v', version) as event_description,
    impact_level,
    affected_regions
  FROM deployments_log
  WHERE deployment_time >= CURRENT_DATE - INTERVAL '7 days'

  UNION ALL

  -- Feature flags
  SELECT
    change_time,
    'feature_flag',
    CONCAT('Flag: ', flag_name, ' = ', new_value),
    'medium',
    'all'
  FROM feature_flag_changes
  WHERE change_time >= CURRENT_DATE - INTERVAL '7 days'

  UNION ALL

  -- Experiments
  SELECT
    launch_time,
    'experiment',
    CONCAT('Experiment: ', experiment_name, ' (', variant_count, ' variants)'),
    'high',
    regions
  FROM experiments
  WHERE launch_time >= CURRENT_DATE - INTERVAL '7 days'

  UNION ALL

  -- Incidents
  SELECT
    incident_start,
    'incident',
    CONCAT('Incident: ', title, ' - SEV', severity),
    CASE severity
      WHEN 1 THEN 'critical'
      WHEN 2 THEN 'high'
      ELSE 'medium'
    END,
    affected_services
  FROM incidents
  WHERE incident_start >= CURRENT_DATE - INTERVAL '7 days'

  UNION ALL

  -- Marketing campaigns
  SELECT
    campaign_start,
    'marketing',
    CONCAT('Campaign: ', campaign_name, ' (', channel, ')'),
    'medium',
    target_segments
  FROM marketing_campaigns
  WHERE campaign_start >= CURRENT_DATE - INTERVAL '7 days'
),
metric_timeline AS (
  SELECT
    DATE_TRUNC('hour', {timestamp_col}) as metric_hour,
    COUNT(*) as hourly_events,
    COUNT(DISTINCT {user_id_col}) as hourly_users,
    AVG({metric_col}) as hourly_avg_metric,
    LAG(COUNT(*)) OVER (ORDER BY DATE_TRUNC('hour', {timestamp_col})) as prev_hour_events,
    (COUNT(*) - LAG(COUNT(*)) OVER (ORDER BY DATE_TRUNC('hour', {timestamp_col})))::FLOAT /
      NULLIF(LAG(COUNT(*)) OVER (ORDER BY DATE_TRUNC('hour', {timestamp_col})), 0) * 100 as hour_over_hour_change
  FROM {fact_table}
  WHERE {timestamp_col} >= CURRENT_DATE - INTERVAL '7 days'
  GROUP BY 1
),
correlation_analysis AS (
  SELECT
    s.event_time,
    s.event_category,
    s.event_description,
    s.impact_level,
    m.metric_hour,
    m.hourly_events,
    m.hour_over_hour_change,
    ABS(EXTRACT(EPOCH FROM (m.metric_hour - s.event_time))/3600) as hours_between,
    CASE
      WHEN ABS(EXTRACT(EPOCH FROM (m.metric_hour - s.event_time))) < 3600 THEN 'Within 1 hour'
      WHEN ABS(EXTRACT(EPOCH FROM (m.metric_hour - s.event_time))) < 21600 THEN 'Within 6 hours'
      WHEN ABS(EXTRACT(EPOCH FROM (m.metric_hour - s.event_time))) < 86400 THEN 'Within 24 hours'
      ELSE 'More than 24 hours'
    END as proximity
  FROM system_timeline s
  CROSS JOIN metric_timeline m
  WHERE ABS(m.hour_over_hour_change) > 10  -- Only significant changes
    AND ABS(EXTRACT(EPOCH FROM (m.metric_hour - s.event_time))) < 86400  -- Within 24 hours
)
SELECT *
FROM correlation_analysis
ORDER BY hours_between ASC, ABS(hour_over_hour_change) DESC;
```

### Cohort Analysis

```sql
-- Deep cohort behavioral analysis
WITH user_cohorts AS (
  SELECT
    {user_id_col},
    DATE_TRUNC('week', MIN({timestamp_col})) as cohort_week,
    MIN({timestamp_col}) as first_activity,
    MAX({timestamp_col}) as last_activity,
    COUNT(DISTINCT DATE({timestamp_col})) as active_days,
    COUNT(DISTINCT WEEK({timestamp_col})) as active_weeks
  FROM {fact_table}
  WHERE {timestamp_col} >= CURRENT_DATE - INTERVAL '90 days'
  GROUP BY 1
),
cohort_behavior AS (
  SELECT
    c.cohort_week,
    DATE_TRUNC('week', f.{timestamp_col}) as activity_week,
    (DATE_TRUNC('week', f.{timestamp_col}) - c.cohort_week) / 7 as weeks_since_start,
    COUNT(DISTINCT c.{user_id_col}) as cohort_users,
    SUM(f.{metric_col}) as total_metric,
    AVG(f.{metric_col}) as avg_metric_per_event,
    SUM(f.{metric_col}) / COUNT(DISTINCT c.{user_id_col}) as avg_metric_per_user,
    COUNT(*) / COUNT(DISTINCT c.{user_id_col}) as events_per_user
  FROM user_cohorts c
  JOIN {fact_table} f ON c.{user_id_col} = f.{user_id_col}
  GROUP BY 1, 2, 3
),
cohort_retention AS (
  SELECT
    cohort_week,
    weeks_since_start,
    cohort_users,
    FIRST_VALUE(cohort_users) OVER (PARTITION BY cohort_week ORDER BY weeks_since_start) as initial_cohort_size,
    ROUND(100.0 * cohort_users / FIRST_VALUE(cohort_users) OVER (PARTITION BY cohort_week ORDER BY weeks_since_start), 2) as retention_rate,
    avg_metric_per_user,
    events_per_user,
    LAG(avg_metric_per_user) OVER (PARTITION BY cohort_week ORDER BY weeks_since_start) as prev_week_metric,
    ROUND((avg_metric_per_user - LAG(avg_metric_per_user) OVER (PARTITION BY cohort_week ORDER BY weeks_since_start))::NUMERIC /
          NULLIF(LAG(avg_metric_per_user) OVER (PARTITION BY cohort_week ORDER BY weeks_since_start), 0) * 100, 2) as metric_growth
  FROM cohort_behavior
  WHERE cohort_week >= CURRENT_DATE - INTERVAL '12 weeks'
)
SELECT * FROM cohort_retention
ORDER BY cohort_week DESC, weeks_since_start;
```

### Error Analysis

```sql
-- Investigate errors and failures
WITH error_analysis AS (
  SELECT
    DATE_TRUNC('hour', {error_timestamp_col}) as error_hour,
    {error_type_col} as error_type,
    {error_code_col} as error_code,
    {error_message_col} as error_message,
    {service_col} as service,
    {endpoint_col} as endpoint,
    COUNT(*) as error_count,
    COUNT(DISTINCT {user_id_col}) as affected_users,
    COUNT(DISTINCT {session_id_col}) as affected_sessions,
    ARRAY_AGG(DISTINCT {stack_trace_col} LIMIT 5) as sample_stack_traces
  FROM {error_logs_table}
  WHERE {error_timestamp_col} >= CURRENT_DATE - INTERVAL '7 days'
  GROUP BY 1, 2, 3, 4, 5, 6
),
error_trends AS (
  SELECT
    error_hour,
    error_type,
    error_code,
    service,
    error_count,
    affected_users,
    LAG(error_count) OVER (PARTITION BY error_type, error_code ORDER BY error_hour) as prev_hour_count,
    ROUND((error_count - LAG(error_count) OVER (PARTITION BY error_type, error_code ORDER BY error_hour))::NUMERIC /
          NULLIF(LAG(error_count) OVER (PARTITION BY error_type, error_code ORDER BY error_hour), 0) * 100, 2) as error_growth,
    SUM(error_count) OVER (PARTITION BY error_type, error_code ORDER BY error_hour ROWS BETWEEN 23 PRECEDING AND CURRENT ROW) as rolling_24h_errors
  FROM error_analysis
)
SELECT * FROM error_trends
WHERE error_count > 100  -- Focus on significant errors
   OR error_growth > 500  -- Or rapidly growing errors
ORDER BY error_hour DESC, error_count DESC;
```

### Discovery Summary

```sql
-- Automated root cause ranking
WITH impact_analysis AS (
  SELECT
    'segment' as analysis_type,
    segment_name,
    segment_value,
    affected_users,
    affected_revenue,
    confidence_score,
    suggested_action
  FROM (
    -- Identify highest impact segments
    SELECT
      dimension_name as segment_name,
      dimension_value as segment_value,
      user_count as affected_users,
      revenue_impact as affected_revenue,
      correlation_coefficient as confidence_score,
      CASE
        WHEN correlation_coefficient > 0.8 THEN 'Immediate investigation required'
        WHEN correlation_coefficient > 0.6 THEN 'High priority investigation'
        ELSE 'Monitor closely'
      END as suggested_action
    FROM segment_impact_analysis
    WHERE analysis_date = CURRENT_DATE
  ) segment_impacts

  UNION ALL

  SELECT
    'technical' as analysis_type,
    issue_category,
    issue_description,
    affected_count,
    0 as affected_revenue,
    severity_score,
    remediation_action
  FROM technical_issues
  WHERE detection_time >= CURRENT_DATE - INTERVAL '24 hours'

  UNION ALL

  SELECT
    'behavioral' as analysis_type,
    pattern_name,
    pattern_description,
    users_affected,
    revenue_at_risk,
    pattern_confidence,
    recommended_response
  FROM behavioral_patterns
  WHERE identified_date = CURRENT_DATE
)
SELECT *
FROM impact_analysis
ORDER BY confidence_score DESC, affected_revenue DESC, affected_users DESC
LIMIT 20;
```

---

## Resolution Framework

### Immediate Actions Checklist
1. **Scope Assessment**
   - [ ] Quantify impact (users, revenue, regions)
   - [ ] Identify critical vs non-critical segments
   - [ ] Calculate business impact per hour
   - [ ] Determine if escalation needed

2. **Quick Wins**
   - [ ] Check for obvious configuration issues
   - [ ] Verify third-party service status
   - [ ] Review recent deployments for rollback candidates
   - [ ] Check feature flags for quick toggles

3. **Communication**
   - [ ] Create incident channel/war room
   - [ ] Notify stakeholders with initial assessment
   - [ ] Update status page if customer-facing
   - [ ] Prepare customer communication if needed

### Investigation Actions
1. **Data Gathering**
   - [ ] Pull detailed logs for affected period
   - [ ] Export raw data for offline analysis
   - [ ] Gather user feedback/support tickets
   - [ ] Review monitoring dashboards

2. **Cross-functional Review**
   - [ ] Engineering: Recent code changes
   - [ ] Product: Feature releases/experiments
   - [ ] Marketing: Campaign launches
   - [ ] Infrastructure: System changes

3. **Testing & Validation**
   - [ ] Reproduce issue in test environment
   - [ ] Validate fix before deployment
   - [ ] Plan rollout strategy (gradual vs full)
   - [ ] Prepare rollback plan

### Resolution Tracking
1. **Implementation**
   - [ ] Deploy fix with proper monitoring
   - [ ] Verify metric recovery
   - [ ] Monitor for side effects
   - [ ] Document changes made

2. **Validation**
   - [ ] Confirm metric return to baseline
   - [ ] Verify no new issues introduced
   - [ ] Check all segments recovered
   - [ ] Validate with sample of affected users

3. **Post-Incident**
   - [ ] Schedule post-mortem (within 48 hours)
   - [ ] Document root cause and timeline
   - [ ] Identify prevention measures
   - [ ] Update runbooks and alerts
   - [ ] Share learnings with team

### Escalation Criteria
- Revenue impact > ${threshold} per hour
- User impact > {threshold}% of DAU
- Complete service outage
- Data loss or corruption
- Security implications
- Regulatory compliance issues

---

## Best Practices & Tips

### Investigation Principles
1. **Trust but Verify** - Validate data quality before conclusions
2. **Correlation ≠ Causation** - Look for multiple evidence points
3. **Segment Aggressively** - Aggregates hide insights
4. **Time is Critical** - Every hour of delay costs money/trust
5. **Document Everything** - Future you will thank you

### Common Pitfalls to Avoid
- Anchoring on first hypothesis
- Ignoring data quality issues
- Missing timezone considerations
- Overlooking gradual changes
- Forgetting about caching effects
- Not checking for sampling biases
- Assuming single root cause

### Key Questions to Ask
1. When exactly did the change start?
2. Was the change gradual or sudden?
3. Which segments are most affected?
4. What changed in the system around that time?
5. Are there any data quality issues?
6. Is this a new problem or recurring?
7. What's the business impact per hour?
8. Do we have similar historical incidents?

### Tools & Resources
- SQL IDE (for ad-hoc analysis)
- Time series visualization tools
- Log aggregation systems
- APM/monitoring platforms
- A/B testing platforms
- Incident management tools
- Communication channels

---

## Appendix: Useful SQL Patterns

### Pattern 1: Rolling Statistics
```sql
SELECT
  period,
  metric_value,
  AVG(metric_value) OVER (ORDER BY period ROWS BETWEEN 6 PRECEDING AND CURRENT ROW) as rolling_7_avg,
  AVG(metric_value) OVER (ORDER BY period ROWS BETWEEN 29 PRECEDING AND CURRENT ROW) as rolling_30_avg,
  STDDEV(metric_value) OVER (ORDER BY period ROWS BETWEEN 29 PRECEDING AND CURRENT ROW) as rolling_30_stddev
FROM metrics;
```

### Pattern 2: Period Comparisons
```sql
SELECT
  current_period,
  metric_value,
  LAG(metric_value, 1) OVER (ORDER BY period) as prev_period,
  LAG(metric_value, 7) OVER (ORDER BY period) as same_day_last_week,
  LAG(metric_value, 30) OVER (ORDER BY period) as same_day_last_month,
  LAG(metric_value, 365) OVER (ORDER BY period) as same_day_last_year
FROM metrics;
```

### Pattern 3: Percentile Analysis
```sql
SELECT
  segment,
  PERCENTILE_CONT(0.01) WITHIN GROUP (ORDER BY metric) as p1,
  PERCENTILE_CONT(0.25) WITHIN GROUP (ORDER BY metric) as p25,
  PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY metric) as p50,
  PERCENTILE_CONT(0.75) WITHIN GROUP (ORDER BY metric) as p75,
  PERCENTILE_CONT(0.99) WITHIN GROUP (ORDER BY metric) as p99
FROM user_metrics
GROUP BY segment;
```

### Pattern 4: Outlier Detection
```sql
WITH stats AS (
  SELECT
    AVG(metric) as mean,
    STDDEV(metric) as stddev
  FROM metrics
)
SELECT
  *,
  (metric - mean) / NULLIF(stddev, 0) as z_score
FROM metrics
CROSS JOIN stats
WHERE ABS((metric - mean) / NULLIF(stddev, 0)) > 3;
```

---

*Note: Replace all placeholders in `{brackets}` with actual column names and table names from your data warehouse.*