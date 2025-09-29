# Metrics Alert Investigation Flow - Mermaid Diagram

## Alert Lifecycle & Investigation Workflow

```mermaid
flowchart TB
    subgraph Detection["Detection Layer"]
        M1[Metric Stream 1]
        M2[Metric Stream 2]
        M3[Metric Stream N]

        AD1[Statistical Anomaly<br>Z-score > 3]
        AD2[Threshold Breach<br>Fixed Rules]
        AD3[ML Detection<br>Forecasting]

        CORR[Correlation Engine<br>Multi-metric Analysis]
    end

    subgraph Enrichment["Enrichment & Context"]
        DIM[Dimension Lookup<br>User/Product/Geo]
        HIST[Historical Context<br>Past 30 days]
        DEP[Deployment Events<br>Recent Changes]
        INC[Incident History<br>Similar Patterns]
    end

    subgraph AlertGen["Alert Generation"]
        SCORE[Alert Scoring<br>Severity Calculator]
        DEDUP[Deduplication<br>Group Similar]
        PRIO[Prioritization<br>Business Impact]
        ROUTE[Alert Router<br>Team Assignment]
    end

    subgraph Investigation["Investigation Tools"]
        subgraph AutoInvest["Automated Investigation"]
            SEG[Segment Analysis<br>Find Affected Groups]
            TIME[Timeline Analysis<br>Correlate Events]
            DRILL[Auto Drill-down<br>Dimension Breakdown]
            ROOT[Root Cause Ranking<br>Probable Causes]
        end

        subgraph ManualInvest["Manual Investigation"]
            QUERY[SQL Query Interface<br>Ad-hoc Analysis]
            VIZ[Visualization Tools<br>Interactive Charts]
            COMP[Comparison Tool<br>WoW/MoM/YoY]
            TRACE[Trace Explorer<br>Event Timeline]
        end
    end

    subgraph Resolution["Resolution & Action"]
        TRIAGE[Triage Decision<br>Investigate/Dismiss/Escalate]
        TICKET[Ticket Creation<br>Jira/ServiceNow]
        RUNBOOK[Runbook Execution<br>Automated Fixes]
        ROLLBACK[Rollback Trigger<br>Revert Changes]
        COMM[Communication<br>Status Updates]
    end

    subgraph Learning["Learning & Improvement"]
        POST[Post-mortem<br>Document Findings]
        TUNE[Alert Tuning<br>Adjust Thresholds]
        PATTERN[Pattern Library<br>Known Issues]
        ML_TRAIN[ML Training<br>Improve Models]
    end

    %% Detection Flow
    M1 & M2 & M3 --> AD1 & AD2 & AD3
    AD1 & AD2 & AD3 --> CORR

    %% Enrichment Flow
    CORR --> SCORE
    DIM & HIST & DEP & INC --> SCORE

    %% Alert Generation Flow
    SCORE --> DEDUP --> PRIO --> ROUTE

    %% Investigation Flow
    ROUTE --> SEG & TIME & DRILL & ROOT
    ROUTE --> QUERY & VIZ & COMP & TRACE

    %% Resolution Flow
    SEG & TIME & DRILL & ROOT --> TRIAGE
    QUERY & VIZ & COMP & TRACE --> TRIAGE

    TRIAGE --> TICKET & RUNBOOK & ROLLBACK & COMM

    %% Learning Flow
    TICKET --> POST
    POST --> TUNE & PATTERN & ML_TRAIN

    %% Feedback Loops
    TUNE -.-> AD1 & AD2 & AD3
    PATTERN -.-> ROOT
    ML_TRAIN -.-> AD3

    %% Styling
    classDef detection fill:#e3f2fd,stroke:#1976d2,stroke-width:2px
    classDef enrichment fill:#f3e5f5,stroke:#7b1fa2,stroke-width:2px
    classDef alertgen fill:#fff3e0,stroke:#f57c00,stroke-width:2px
    classDef auto fill:#e8f5e9,stroke:#388e3c,stroke-width:2px
    classDef manual fill:#fafafa,stroke:#616161,stroke-width:2px
    classDef resolution fill:#ffebee,stroke:#d32f2f,stroke-width:2px
    classDef learning fill:#e0f2f1,stroke:#00796b,stroke-width:2px

    class M1,M2,M3,AD1,AD2,AD3,CORR detection
    class DIM,HIST,DEP,INC enrichment
    class SCORE,DEDUP,PRIO,ROUTE alertgen
    class SEG,TIME,DRILL,ROOT auto
    class QUERY,VIZ,COMP,TRACE manual
    class TRIAGE,TICKET,RUNBOOK,ROLLBACK,COMM resolution
    class POST,TUNE,PATTERN,ML_TRAIN learning
```

## Investigation Decision Tree

```mermaid
flowchart TD
    START[Alert Triggered]

    START --> CHECK1{Data Quality<br>Issue?}
    CHECK1 -->|Yes| DQ[Investigate Pipeline<br>Check Ingestion]
    CHECK1 -->|No| CHECK2{Known Pattern?}

    CHECK2 -->|Yes| KNOWN[Apply Known<br>Resolution]
    CHECK2 -->|No| CHECK3{Single Dimension<br>Affected?}

    CHECK3 -->|Yes| SINGLE[Investigate Specific<br>Segment/Feature]
    CHECK3 -->|No| CHECK4{Gradual or<br>Sudden?}

    CHECK4 -->|Gradual| BEHAVIOR[User Behavior<br>Analysis]
    CHECK4 -->|Sudden| CHECK5{Deployment<br>Correlation?}

    CHECK5 -->|Yes| DEPLOY[Check Recent<br>Changes]
    CHECK5 -->|No| CHECK6{External<br>Factor?}

    CHECK6 -->|Yes| EXTERNAL[Check External<br>Dependencies]
    CHECK6 -->|No| DEEP[Deep Dive<br>Multi-factor Analysis]

    DQ --> FIX_DQ[Fix Pipeline]
    KNOWN --> APPLY[Apply Fix]
    SINGLE --> FIX_SEG[Targeted Fix]
    BEHAVIOR --> MONITOR[Monitor Trend]
    DEPLOY --> ROLLBACK[Rollback/Fix]
    EXTERNAL --> MITIGATE[Mitigation]
    DEEP --> RCA[Root Cause<br>Analysis]

    FIX_DQ & APPLY & FIX_SEG & MONITOR & ROLLBACK & MITIGATE & RCA --> DOC[Document<br>Resolution]

    DOC --> END[Close Alert]

    style START fill:#bbdefb
    style END fill:#c8e6c9
    style DOC fill:#fff9c4
```

## Alert Severity Matrix

```mermaid
quadrantChart
    title Alert Severity and Response Matrix
    x-axis Low Impact --> High Impact
    y-axis Low Urgency --> High Urgency
    quadrant-1 Critical: Immediate Response
    quadrant-2 High: Quick Investigation
    quadrant-3 Medium: Scheduled Review
    quadrant-4 Low: Monitor

    Payment Processing Failure: [0.9, 0.95]
    Login Service Down: [0.85, 0.9]
    Search Latency Spike: [0.6, 0.7]
    Report Generation Slow: [0.3, 0.4]
    Documentation Page Views Drop: [0.2, 0.2]
    API Rate Limit Reached: [0.7, 0.8]
    Database Connection Pool Full: [0.8, 0.85]
    Cache Hit Rate Drop: [0.5, 0.6]
    Batch Job Delay: [0.4, 0.3]
    Storage 80% Full: [0.6, 0.5]
```

## Investigation Workflow States

```mermaid
stateDiagram-v2
    [*] --> Detected: Alert Triggered

    Detected --> Enriched: Add Context
    Enriched --> Triaged: Assign Priority

    Triaged --> Investigating: Assigned to Team
    Triaged --> Dismissed: False Positive

    Investigating --> RootCauseFound: Analysis Complete
    Investigating --> Escalated: Need Help

    RootCauseFound --> Fixing: Solution Identified
    Escalated --> Investigating: Additional Resources

    Fixing --> Validating: Fix Applied
    Validating --> Resolved: Metrics Normal
    Validating --> Fixing: Fix Failed

    Resolved --> Documented: Post-mortem
    Documented --> [*]: Alert Closed
    Dismissed --> [*]: Alert Closed

    note right of Investigating
        Average Time: 15-30 min
        Tools: SQL, Dashboards
        Runbooks Available
    end note

    note left of Fixing
        May trigger:
        - Rollback
        - Hotfix
        - Config Change
    end note
```

## Key Investigation Queries

### 1. Segment Impact Analysis
```sql
-- Which segments are most affected?
WITH segment_metrics AS (
  SELECT
    dimension,
    dimension_value,
    current_value,
    baseline_value,
    (current_value - baseline_value) / baseline_value * 100 as pct_change,
    affected_users,
    revenue_impact
  FROM alert_investigation_view
  WHERE alert_id = {{alert_id}}
)
SELECT * FROM segment_metrics
WHERE ABS(pct_change) > 10
ORDER BY ABS(revenue_impact) DESC;
```

### 2. Timeline Correlation
```sql
-- What changed around the time of the alert?
WITH timeline AS (
  SELECT
    event_time,
    event_type,
    description,
    ABS(EXTRACT(EPOCH FROM (event_time - alert_time))/3600) as hours_from_alert
  FROM system_events
  WHERE event_time BETWEEN alert_time - INTERVAL '24 hours'
                      AND alert_time + INTERVAL '2 hours'
)
SELECT * FROM timeline
ORDER BY hours_from_alert;
```

### 3. Root Cause Ranking
```sql
-- Rank probable root causes
WITH causes AS (
  SELECT
    cause_type,
    cause_description,
    confidence_score,
    supporting_evidence,
    similar_past_incidents
  FROM root_cause_analysis
  WHERE alert_id = {{alert_id}}
)
SELECT * FROM causes
ORDER BY confidence_score DESC
LIMIT 5;
```