# Product Sense - Metrics Investigation Framework Examples

## Overview
This document provides comprehensive examples of the Product Sense framework for investigating significant metric movements at Atlassian. Each example demonstrates the systematic approach to identifying root causes through structured analysis.

## Investigation Framework Structure

Each investigation follows four key phases:
1. **Initial Hypotheses Formation** - Categorizing potential causes
2. **SQL-Driven Investigation** - Data validation and segmentation
3. **Data Quality Checks** - Ensuring data integrity
4. **Root Cause Analysis** - Systematic identification of issues

---

## Example 1: Task Creation Rate -15% Week-over-Week Drop

### Scenario
**Metric Alert**: Task creation rate dropped 15% WoW across all Atlassian products
**Impact**: Potential revenue impact from reduced user engagement
**Priority**: P1 - Core user action metric

### Phase 1: Initial Hypotheses Formation

```
External Factors:
- Q4 holiday season (Thanksgiving week)
- Major enterprise customer churn (check account management)
- Industry-wide downturn affecting B2B SaaS

Product Changes:
- Recent UI redesign of task creation flow (deployed Tuesday)
- New mandatory fields added to task forms
- Mobile app update with navigation changes

Technical Issues:
- API rate limiting introduced last week
- Mobile app crash reports increasing
- Database performance degradation

User Behavior Shifts:
- Users migrating to competitor tools
- Workflow changes due to remote work policies
- Seasonal planning cycle changes
```

### Phase 2: SQL Investigation

#### Step 1: Validate Metric Calculation
```sql
-- Validate the metric calculation and identify anomalies
WITH metric_validation AS (
  SELECT
    DATE_TRUNC('week', created_at) as week,
    COUNT(*) as tasks_created,
    COUNT(DISTINCT user_id) as unique_creators,
    COUNT(DISTINCT workspace_id) as active_workspaces,
    AVG(tasks_per_user) as avg_tasks_per_user,
    PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY tasks_per_user) as median_tasks,
    PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY tasks_per_user) as p95_tasks
  FROM fact_task_events
  WHERE event_type = 'task_created'
    AND created_at >= CURRENT_DATE - INTERVAL '4 weeks'
  GROUP BY 1
)
SELECT
  *,
  LAG(tasks_created) OVER (ORDER BY week) as prev_week_tasks,
  (tasks_created - LAG(tasks_created) OVER (ORDER BY week))::FLOAT /
    NULLIF(LAG(tasks_created) OVER (ORDER BY week), 0) * 100 as pct_change
FROM metric_validation
ORDER BY week DESC;
```

#### Step 2: Segment Analysis
```sql
-- Deep dive into segments to isolate the issue
WITH segment_breakdown AS (
  SELECT
    DATE_TRUNC('week', created_at) as week,
    product_line, -- Jira, Confluence, Trello
    user_segment, -- Free, Standard, Premium, Enterprise
    device_type,  -- Web, iOS, Android, API
    region,       -- NA, EMEA, APAC, LATAM
    COUNT(*) as tasks,
    COUNT(DISTINCT user_id) as unique_users,
    LAG(COUNT(*)) OVER (PARTITION BY product_line, user_segment ORDER BY week) as prev_week
  FROM fact_task_events e
  JOIN dim_workspace w ON e.workspace_id = w.workspace_id
  WHERE created_at >= CURRENT_DATE - INTERVAL '8 weeks'
  GROUP BY 1,2,3,4,5
)
SELECT
  *,
  (tasks - prev_week)::FLOAT / NULLIF(prev_week, 0) * 100 as pct_change,
  tasks * 100.0 / SUM(tasks) OVER (PARTITION BY week) as pct_of_total
FROM segment_breakdown
WHERE week >= CURRENT_DATE - INTERVAL '2 weeks'
  AND ABS((tasks - prev_week)::FLOAT / NULLIF(prev_week, 0)) > 0.10
ORDER BY ABS(tasks - prev_week) DESC;
```

### Phase 3: Data Quality Checks
```sql
-- Check for data pipeline issues
SELECT
  DATE_TRUNC('hour', ingestion_time) as hour,
  COUNT(*) as events_ingested,
  COUNT(DISTINCT event_id) as unique_events,
  COUNT(*) - COUNT(DISTINCT event_id) as duplicates,
  AVG(EXTRACT(EPOCH FROM (ingestion_time - event_time))) as avg_lag_seconds,
  MAX(EXTRACT(EPOCH FROM (ingestion_time - event_time))) as max_lag_seconds
FROM fact_task_events_raw
WHERE ingestion_time >= CURRENT_DATE - INTERVAL '7 days'
GROUP BY 1
ORDER BY 1 DESC;
```

### Phase 4: Root Cause Analysis

**Timeline Correlation**:
- Mobile app v5.2.0 released Tuesday 2pm UTC
- Task creation drop started Wednesday morning
- 90% correlation with mobile app update rollout

**Cohort Analysis**:
```sql
SELECT
  user_cohort,
  app_version,
  COUNT(DISTINCT user_id) as users,
  AVG(tasks_created_per_user) as avg_tasks,
  PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY tasks_created_per_user) as median_tasks
FROM user_task_metrics
WHERE DATE >= CURRENT_DATE - 7
GROUP BY 1, 2
ORDER BY avg_tasks DESC;
```

**Discovery**:
- 90% of the drop is from Free tier Trello users on mobile (iOS and Android)
- New mobile app release moved task creation button from bottom nav to hamburger menu
- A/B test data shows 40% fewer users finding the new button location
- Heatmap analysis confirms users clicking where old button was

**Resolution**:
- Hot fix to restore button location
- Push notification to re-educate users
- In-app tooltip for button discovery

---

## Example 2: User Engagement Score +25% Overnight Spike

### Scenario
**Metric Alert**: User engagement score increased 25% overnight for Confluence
**Impact**: Potentially false positive affecting executive dashboards
**Priority**: P2 - Data quality concern

### Phase 1: Initial Hypotheses Formation

```
External Factors:
- Major competitor (Notion) experiencing outage
- Viral social media post about Confluence features
- Back-to-school season driving documentation needs

Product Changes:
- New AI-powered content suggestions launched
- Confluence-Jira integration improvements deployed
- Page loading performance improvements (50% faster)

Technical Issues:
- Duplicate event logging bug introduced
- Bot traffic not being filtered
- Event replay from queue processing backlog

Behavioral Shifts:
- Company-wide documentation initiatives
- Seasonal planning driving more collaboration
- Migration from legacy wiki systems
```

### Phase 2: SQL Investigation

#### Check for Data Anomalies
```sql
-- Investigate engagement score components
WITH engagement_components AS (
  SELECT
    DATE(event_time) as date,
    HOUR(event_time) as hour,
    COUNT(DISTINCT session_id) as sessions,
    COUNT(DISTINCT user_id) as users,
    COUNT(*) as total_events,
    COUNT(*)/COUNT(DISTINCT session_id) as events_per_session,
    COUNT(CASE WHEN event_type = 'page_create' THEN 1 END) as creations,
    COUNT(CASE WHEN event_type = 'page_edit' THEN 1 END) as edits,
    COUNT(CASE WHEN event_type = 'comment' THEN 1 END) as comments,
    COUNT(CASE WHEN event_type = 'share' THEN 1 END) as shares
  FROM fact_user_events
  WHERE product = 'Confluence'
    AND event_time >= CURRENT_DATE - INTERVAL '14 days'
  GROUP BY 1, 2
),
hourly_patterns AS (
  SELECT
    date,
    hour,
    total_events,
    LAG(total_events, 24) OVER (ORDER BY date, hour) as same_hour_yesterday,
    total_events - LAG(total_events, 24) OVER (ORDER BY date, hour) as delta,
    (total_events - LAG(total_events, 24) OVER (ORDER BY date, hour))::FLOAT /
      NULLIF(LAG(total_events, 24) OVER (ORDER BY date, hour), 0) * 100 as pct_change
  FROM engagement_components
)
SELECT * FROM hourly_patterns
WHERE ABS(pct_change) > 20
ORDER BY date DESC, hour DESC;
```

#### Deep Dive into Anomalous Segments
```sql
-- Identify which user segments are driving the spike
WITH user_engagement AS (
  SELECT
    date,
    user_cohort,
    feature_area,
    api_client,
    is_automated,
    SUM(engagement_score) as total_score,
    AVG(session_duration) as avg_duration,
    COUNT(DISTINCT user_id) as unique_users,
    COUNT(DISTINCT session_id) as sessions,
    SUM(CASE WHEN is_bot THEN 1 ELSE 0 END) as bot_events
  FROM fact_engagement
  WHERE date >= CURRENT_DATE - 7
  GROUP BY 1, 2, 3, 4, 5
),
engagement_changes AS (
  SELECT
    *,
    LAG(total_score) OVER (PARTITION BY user_cohort, feature_area ORDER BY date) as prev_score,
    (total_score - LAG(total_score) OVER (PARTITION BY user_cohort, feature_area ORDER BY date))::FLOAT /
      NULLIF(LAG(total_score) OVER (PARTITION BY user_cohort, feature_area ORDER BY date), 0) * 100 as dod_change
  FROM user_engagement
)
SELECT * FROM engagement_changes
WHERE date = CURRENT_DATE - 1
  AND ABS(dod_change) > 20
ORDER BY ABS(total_score - prev_score) DESC
LIMIT 20;
```

### Phase 3: Data Quality Validation

```sql
-- Check for duplicate events and processing issues
WITH event_duplication AS (
  SELECT
    event_id,
    user_id,
    event_type,
    event_time,
    COUNT(*) as duplicate_count
  FROM fact_user_events_raw
  WHERE product = 'Confluence'
    AND event_time >= CURRENT_DATE - INTERVAL '3 days'
  GROUP BY 1, 2, 3, 4
  HAVING COUNT(*) > 1
)
SELECT
  DATE(event_time) as date,
  COUNT(*) as duplicate_events,
  COUNT(DISTINCT event_id) as unique_duplicate_ids,
  COUNT(DISTINCT user_id) as affected_users,
  MIN(duplicate_count) as min_duplicates,
  MAX(duplicate_count) as max_duplicates,
  AVG(duplicate_count) as avg_duplicates
FROM event_duplication
GROUP BY 1
ORDER BY 1 DESC;
```

### Phase 4: Root Cause Analysis

**Pattern Recognition**:
1. Spike started exactly at 2:00 AM UTC (scheduled job time)
2. All excess events coming from single API client: "marketing-automation-v2"
3. Events have identical session_ids but different event_ids
4. User agent indicates automated browser (Selenium)

**API Traffic Analysis**:
```sql
SELECT
  api_client,
  user_agent,
  DATE_TRUNC('hour', request_time) as hour,
  COUNT(*) as requests,
  COUNT(DISTINCT ip_address) as unique_ips,
  COUNT(DISTINCT user_id) as unique_users,
  AVG(requests_per_minute) as avg_rpm
FROM api_logs
WHERE request_time >= CURRENT_DATE - INTERVAL '48 hours'
  AND endpoint LIKE '%/events%'
GROUP BY 1, 2, 3
HAVING COUNT(*) > 1000
ORDER BY hour DESC, requests DESC;
```

**Discovery**:
- Marketing team's new automation tool misconfigured
- Creating duplicate page view events every 30 seconds instead of once per session
- Affecting 5,000 marketing workspace users
- Real engagement actually DOWN 3% after filtering duplicates

**Resolution**:
- Immediately disable marketing automation integration
- Backfill correct metrics after deduplication
- Add rate limiting rules for automation clients
- Implement duplicate detection in streaming pipeline

---

## Example 3: Premium Conversion Rate -30% Drop (APAC Region)

### Scenario
**Metric Alert**: Premium subscription conversion rate dropped 30% in APAC region
**Impact**: $2M ARR at risk, affecting quarterly targets
**Priority**: P0 - Direct revenue impact

### Phase 1: Initial Hypotheses Formation

```
External Factors:
- Economic downturn in key APAC markets (recession fears)
- Currency fluctuations making pricing less attractive
- Competitor launched aggressive pricing campaign
- Regulatory changes affecting payment processing

Product Changes:
- Pricing page localization issues
- Feature comparison table updated
- Free tier limits changed
- Trial period reduced from 30 to 14 days

Technical Issues:
- Payment gateway failures for specific currencies
- CDN issues affecting page load times in region
- A/B test misconfiguration
- Cookie/tracking issues preventing attribution

Behavioral Shifts:
- Enterprise buying cycles lengthening
- Shift to annual planning reducing immediate purchases
- Increased price sensitivity in market
```

### Phase 2: SQL Investigation

#### Conversion Funnel Analysis
```sql
-- Detailed funnel analysis by country and currency
WITH conversion_funnel AS (
  SELECT
    DATE_TRUNC('day', event_time) as date,
    country,
    currency,
    payment_method,
    COUNT(DISTINCT CASE WHEN event = 'pricing_page_view' THEN user_id END) as viewed_pricing,
    COUNT(DISTINCT CASE WHEN event = 'trial_started' THEN user_id END) as started_trial,
    COUNT(DISTINCT CASE WHEN event = 'payment_method_added' THEN user_id END) as added_payment,
    COUNT(DISTINCT CASE WHEN event = 'payment_attempted' THEN user_id END) as payment_attempted,
    COUNT(DISTINCT CASE WHEN event = 'payment_succeeded' THEN user_id END) as payment_success,
    COUNT(DISTINCT CASE WHEN event = 'subscription_activated' THEN user_id END) as subscribed
  FROM fact_conversion_events
  WHERE region = 'APAC'
    AND event_time >= CURRENT_DATE - INTERVAL '30 days'
  GROUP BY 1, 2, 3, 4
),
funnel_rates AS (
  SELECT
    date,
    country,
    currency,
    viewed_pricing,
    started_trial,
    payment_attempted,
    payment_success,
    subscribed,
    ROUND(100.0 * started_trial / NULLIF(viewed_pricing, 0), 2) as view_to_trial_rate,
    ROUND(100.0 * payment_attempted / NULLIF(started_trial, 0), 2) as trial_to_attempt_rate,
    ROUND(100.0 * payment_success / NULLIF(payment_attempted, 0), 2) as payment_success_rate,
    ROUND(100.0 * subscribed / NULLIF(started_trial, 0), 2) as trial_to_paid_rate
  FROM conversion_funnel
)
SELECT
  *,
  LAG(trial_to_paid_rate, 7) OVER (PARTITION BY country, currency ORDER BY date) as rate_week_ago,
  trial_to_paid_rate - LAG(trial_to_paid_rate, 7) OVER (PARTITION BY country, currency ORDER BY date) as rate_change
FROM funnel_rates
WHERE date >= CURRENT_DATE - 14
  AND viewed_pricing > 100  -- Filter noise
ORDER BY date DESC, payment_success_rate ASC;
```

#### Payment Error Analysis
```sql
-- Investigate payment failures by error type
WITH payment_errors AS (
  SELECT
    DATE_TRUNC('hour', error_time) as hour,
    error_code,
    error_message,
    payment_provider,
    currency,
    country,
    COUNT(*) as error_count,
    COUNT(DISTINCT user_id) as affected_users,
    COUNT(DISTINCT workspace_id) as affected_workspaces,
    AVG(amount_usd) as avg_transaction_value
  FROM payment_error_logs
  WHERE region = 'APAC'
    AND error_time >= CURRENT_DATE - INTERVAL '7 days'
  GROUP BY 1, 2, 3, 4, 5, 6
),
error_patterns AS (
  SELECT
    error_code,
    error_message,
    currency,
    country,
    SUM(error_count) as total_errors,
    SUM(affected_users) as total_affected_users,
    SUM(affected_users * avg_transaction_value) as potential_revenue_loss,
    ARRAY_AGG(DISTINCT payment_provider) as providers_affected
  FROM payment_errors
  GROUP BY 1, 2, 3, 4
  HAVING SUM(error_count) > 10
)
SELECT * FROM error_patterns
ORDER BY total_affected_users DESC;
```

### Phase 3: Data Quality & Cross-Validation

```sql
-- Cross-validate with payment provider webhooks
WITH internal_payments AS (
  SELECT
    DATE(payment_time) as date,
    currency,
    COUNT(*) as internal_count,
    SUM(amount_usd) as internal_revenue
  FROM fact_payments
  WHERE region = 'APAC'
    AND payment_time >= CURRENT_DATE - 7
  GROUP BY 1, 2
),
provider_payments AS (
  SELECT
    DATE(webhook_time) as date,
    currency,
    COUNT(*) as provider_count,
    SUM(amount_usd) as provider_revenue
  FROM payment_provider_webhooks
  WHERE region = 'APAC'
    AND webhook_time >= CURRENT_DATE - 7
    AND status = 'completed'
  GROUP BY 1, 2
)
SELECT
  i.date,
  i.currency,
  i.internal_count,
  p.provider_count,
  i.internal_count - p.provider_count as discrepancy,
  ROUND((i.internal_count - p.provider_count)::FLOAT / NULLIF(p.provider_count, 0) * 100, 2) as discrepancy_pct
FROM internal_payments i
FULL OUTER JOIN provider_payments p
  ON i.date = p.date AND i.currency = p.currency
ORDER BY ABS(i.internal_count - p.provider_count) DESC;
```

### Phase 4: Root Cause Analysis

**Funnel Breakdown Discovery**:
- View → Trial: Normal (45% rate maintained)
- Trial → Payment Attempt: Normal (62% rate maintained)
- Payment Attempt → Success: CRITICAL DROP (from 92% to 14%)
- Success → Activation: Normal (98% rate maintained)

**Error Log Analysis Results**:
```sql
-- Specific error pattern identified
SELECT
  error_code,
  currencies_affected,
  first_occurrence,
  last_occurrence,
  total_failures,
  estimated_revenue_loss
FROM payment_error_summary
WHERE error_code IN ('CURRENCY_NOT_SUPPORTED', 'INVALID_CURRENCY_CODE')
  AND last_occurrence > CURRENT_DATE - 3;
```

Results:
- Error: "CURRENCY_NOT_SUPPORTED"
- Affected currencies: INR (Indian Rupee), IDR (Indonesian Rupiah)
- Started: Tuesday 14:00 UTC (after payment provider API upgrade)
- Impact: 12,000 failed payment attempts
- Revenue loss: $480,000 potential MRR

**Timeline Correlation**:
1. Monday 23:00 UTC: Payment provider announced API v3 deprecation
2. Tuesday 14:00 UTC: Automatic migration to API v4
3. Tuesday 14:15 UTC: First CURRENCY_NOT_SUPPORTED errors
4. Wednesday 09:00 UTC: 30% conversion drop detected

**Discovery**:
- Payment provider's new API (v4) requires explicit currency configuration
- INR and IDR were not in the approved currency list
- Affecting all Indian and Indonesian customers (40% of APAC revenue)
- Customers seeing generic "Payment failed" message

**Resolution**:
- Immediate: Add INR and IDR to approved currency list
- Short-term: Implement payment retry logic for affected users
- Long-term: Add payment provider integration tests for all currencies
- Customer comms: Email affected users with discount code

---

## Common Patterns & Best Practices

### 1. Investigation Principles
- **Start Broad, Then Narrow**: Begin with high-level metrics, progressively segment
- **Time Correlation is Key**: Always map changes to deployment/change calendars
- **Data Quality First**: Validate data integrity before drawing conclusions
- **Multiple Data Sources**: Cross-reference metrics, logs, errors, and user feedback
- **Segment Everything**: Breaking down by product/user/geo often reveals root cause

### 2. SQL Investigation Patterns

#### Pattern A: Time Series Decomposition
```sql
WITH time_series AS (
  SELECT
    date_trunc('hour', timestamp) as period,
    metric_value,
    -- Decompose into components
    AVG(metric_value) OVER (ORDER BY date_trunc('hour', timestamp) ROWS BETWEEN 23 PRECEDING AND CURRENT ROW) as daily_avg,
    AVG(metric_value) OVER (ORDER BY date_trunc('hour', timestamp) ROWS BETWEEN 167 PRECEDING AND CURRENT ROW) as weekly_avg,
    STDDEV(metric_value) OVER (ORDER BY date_trunc('hour', timestamp) ROWS BETWEEN 167 PRECEDING AND CURRENT ROW) as weekly_stddev
  FROM metrics
)
SELECT
  period,
  metric_value,
  daily_avg,
  weekly_avg,
  (metric_value - weekly_avg) / NULLIF(weekly_stddev, 0) as z_score
FROM time_series
WHERE ABS((metric_value - weekly_avg) / NULLIF(weekly_stddev, 0)) > 3  -- 3 sigma events
ORDER BY period DESC;
```

#### Pattern B: Cohort Comparison
```sql
WITH cohort_metrics AS (
  SELECT
    cohort_week,
    weeks_since_start,
    user_segment,
    AVG(metric_value) as avg_metric,
    PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY metric_value) as median_metric,
    COUNT(DISTINCT user_id) as cohort_size
  FROM user_cohorts
  GROUP BY 1, 2, 3
)
SELECT
  c1.cohort_week as test_cohort,
  c2.cohort_week as control_cohort,
  c1.weeks_since_start,
  c1.avg_metric as test_metric,
  c2.avg_metric as control_metric,
  (c1.avg_metric - c2.avg_metric) / NULLIF(c2.avg_metric, 0) * 100 as lift_pct
FROM cohort_metrics c1
JOIN cohort_metrics c2
  ON c1.weeks_since_start = c2.weeks_since_start
  AND c1.user_segment = c2.user_segment
WHERE c1.cohort_week = '2024-01-01'  -- test group
  AND c2.cohort_week = '2023-12-01'  -- control group
ORDER BY c1.weeks_since_start;
```

### 3. Investigation Checklist

- [ ] **Validate the metric calculation** - Is the metric being computed correctly?
- [ ] **Check data quality** - Are there duplicates, missing data, or pipeline delays?
- [ ] **Segment by all dimensions** - Product, user tier, geography, device, etc.
- [ ] **Correlate with events** - Deployments, experiments, marketing campaigns
- [ ] **Check upstream dependencies** - API changes, third-party service issues
- [ ] **Review error logs** - Application errors, payment failures, integration issues
- [ ] **Validate with alternative sources** - Cross-check with different data sources
- [ ] **Consider seasonality** - Day of week, month, holidays, business cycles
- [ ] **Look for gradual vs sudden** - Gradual might be behavioral, sudden likely technical
- [ ] **Calculate business impact** - Revenue, user engagement, customer satisfaction

### 4. Resolution Templates

#### Technical Issues
1. Identify affected systems/services
2. Rollback if possible
3. Implement fix
4. Validate metrics recovery
5. Post-mortem and prevention

#### Product Changes
1. A/B test to validate impact
2. Iterate on design/functionality
3. User education if needed
4. Monitor adoption metrics
5. Document learnings

#### External Factors
1. Quantify impact
2. Adjust forecasts/targets
3. Communicate to stakeholders
4. Develop mitigation strategies
5. Monitor for recovery

---

## Key Takeaways

1. **Speed Matters**: Every hour of delayed detection costs revenue and user trust
2. **Segmentation Reveals Truth**: Aggregate metrics hide critical insights
3. **Multiple Hypotheses**: Don't anchor on first assumption, explore systematically
4. **Data Quality is Fundamental**: Bad data leads to bad decisions
5. **Cross-Functional Collaboration**: Most issues span product, engineering, and operations
6. **Documentation is Critical**: Clear runbooks speed up future investigations
7. **Automation Helps**: Automated anomaly detection catches issues faster
8. **Learn from Patterns**: Similar issues often have similar root causes

## Tools & Technologies Used

- **SQL/Analytics**: Redshift, Snowflake, BigQuery
- **Time Series DB**: TimescaleDB, InfluxDB
- **Monitoring**: Datadog, New Relic, CloudWatch
- **Visualization**: Tableau, Looker, Grafana
- **Alerting**: PagerDuty, Slack, Email
- **Experimentation**: Optimizely, LaunchDarkly
- **Error Tracking**: Sentry, Rollbar