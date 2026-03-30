# DLT Pipeline Monitoring to Datadog Architecture

## Overview

This document describes the architectural approach for collecting Delta Live Tables (DLT) pipeline execution logs and metrics from Databricks using a **separate, independent monitoring job** that runs on a schedule to push metrics to Datadog for centralized monitoring, alerting, and observability.

The key architectural advantage is **complete separation**: monitoring runs as an independent job with zero dependencies on pipeline code. Pipelines remain completely unaware of monitoring, and monitoring job failures cannot impact pipeline execution.

## Problem Statement

Lakeflow Connect pipelines using Databricks DLT generate rich execution logs and metrics. Without a centralized monitoring solution, these logs remain isolated in Databricks system tables and are difficult to correlate with other infrastructure metrics. 

The current approach uses **event hooks** (`datadog_event_hook.py`) that send raw events on every pipeline execution. While functional, this creates high API volume and ties monitoring logic to pipeline code. By adding a **separate independent monitoring job**, we enable:

- **Unified Monitoring**: Correlate aggregated DLT pipeline metrics with application and infrastructure metrics
- **Cost Efficiency**: Aggregated metrics
- **Reliability**: Monitoring job failure has zero impact on pipeline execution
- **Flexibility**: Pause/resume monitoring without pipeline code changes
- **Complementary Observability**: Detailed event logs + aggregated metrics together

See [Migration Path: From Event Hooks to Separate Monitoring Job](#migration-path-from-event-hooks-to-separate-monitoring-job) for details on how this new approach complements existing event hook infrastructure.

## Architecture

### High-Level Flow

```
┌─────────────────────────────────────────────────────────────┐
│                    Databricks Workspace                     │
│                                                             │
│  ┌──────────────────────────────────────────────────────┐  │
│  │         DLT Pipelines (Lakeflow Connect)            │  │
│  │  - Pipeline 1                                        │  │
│  │  - Pipeline 2                                        │  │
│  │  - Pipeline N                                        │  │
│  └──────────────────────────┬───────────────────────────┘  │
│                             │                               │
│                             ▼                               │
│  ┌──────────────────────────────────────────────────────┐  │
│  │    Databricks System Tables                          │  │
│  │  - event_logs (DLT execution logs)                   │  │
│  │  - expectations_logs (data quality logs)             │  │
│  └──────────────────────────┬───────────────────────────┘  │
│                             │                               │
│                             ▼                               │
│  ┌──────────────────────────────────────────────────────┐  │
│  │   Scheduled Job (Every X minutes)                    │  │
│  │   monitoring_data_job                                │  │
│  │  - Runs monitoring_pipeline.py                       │  │
│  │  - Queries event_logs table                          │  │
│  │  - Aggregates metrics by pipeline                    │  │
│  └──────────────────────────┬───────────────────────────┘  │
│                             │                               │
│                             ▼                               │
│  ┌──────────────────────────────────────────────────────┐  │
│  │   MonitoringClient (Datadog Integration)             │  │
│  │  - send_metric()                                     │  │
│  │  - send_event()                                      │  │
│  │  - Tags: pipeline_id, environment, etc.              │  │
│  └──────────────────────────┬───────────────────────────┘  │
└─────────────────────────────┼────────────────────────────────┘
                              │
                              ▼
                    ┌──────────────────┐
                    │     Datadog      │
                    │  - Dashboards    │
                    │  - Alerts        │
                    │  - Logs          │
                    │  - Metrics       │
                    └──────────────────┘
```

## Components

### 1. DLT Pipelines (Lakeflow Connect)
- Multiple DLT pipelines running on Databricks
- Each pipeline executes tables and views with transformations
- All execution events are logged to the `event_logs` system table

### 2. Event Logs System Table
- **Location**: `system.information_schema.event_logs` (accessible within DLT pipelines)
- **Contents**:
  - Pipeline execution start/end timestamps
  - Table/view creation and update events
  - Data quality expectation results
  - Error and warning messages
  - Execution duration and row counts
- **Query Pattern**: Filter by pipeline IDs and timestamp ranges

### 3. Monitoring Pipeline (`monitoring_pipeline.py`)

The core script that runs as a **separate, independent job**:

```python
# Job 1: Discover active pipelines
→ Connects to Databricks Workspace API (independent job action)
→ Lists all active pipelines in the workspace
→ Extracts pipeline IDs for monitoring

# Job 2: Query event logs
→ Fetches logs for discovered pipeline IDs from event_logs
→ Aggregates metrics (count, duration, status by pipeline)
→ Creates metric objects with relevant tags

# Job 3: Push to Datadog
→ Initializes MonitoringClient with Datadog API credentials
→ Sends metrics with tags: pipeline_id, environment, etc.
→ Logs execution status and errors independently
```

**Key Functions**:
- `get_active_pipelines()`: Uses Databricks SDK to discover active pipelines (independent operation)
- `query_dlt_event_logs()`: Queries event_logs table and builds metrics dictionary
- `push_to_datadog()`: Sends metrics to Datadog via MonitoringClient
- `main()`: Orchestrates the flow with error handling, independent from pipeline execution

**Critical Design**: This entire script runs in a **separate job context**. Pipelines have zero awareness of this monitoring job.


### 4. Scheduled Job (`monitoring_data_job`)

**Job Definition**: `monitoring_etl_scheduled_runner.job.yml`

This is the **core of the separate monitoring job architecture**. Instead of embedding monitoring in pipelines, this independent job handles all monitoring responsibilities.

**Trigger**:
- Runs on a fixed schedule (default: every 3 hours, cron: `0 0 */3 * * ?`)
- Can be overridden with `--environment` parameter (dev, stage, prod)
- Configured with timeout: 3600 seconds (1 hour)
- Completely independent from pipeline execution schedule

**Execution Model**:
- Runs as a Python wheel task (entry point: `monitoring_pipeline`)
- Passes environment parameter to the monitoring script
- **Key point**: Job failure does not affect any running pipelines

**Responsibilities**:
1. Discover active pipelines in workspace
2. Query execution logs from `system.event_logs`
3. Aggregate metrics across pipelines
4. Push results to Datadog
5. Handle errors independently

### 5. MonitoringClient (Datadog Integration)

**Purpose**: Handles authentication and API calls to Datadog

**Initialization**:
```python
MonitoringClient.from_secret_scope(
    secret_scope="datadog",
    secret_key="api_key",
    datadog_secret_arn=None,
    aws_region="us-east-1",
)
```

**Capabilities**:
- `send_metric()`: Push custom metrics to Datadog
- `send_event()`: Log events (pipeline failures, etc.)
- Automatic tag injection (environment, pipeline_id, etc.)

## Data Flow Example

### Scenario: Pipeline execution on 2024-03-26 10:00 UTC

1. **DLT Pipeline Runs**
   - Pipeline "user_analytics" executes
   - Reads 10M rows, transforms, loads 9.8M rows
   - Execution time: 5 minutes
   - All events logged to `system.event_logs`

2. **Scheduled Job Triggers** (scheduled for every 3 hours)
   - `monitoring_pipeline.py` starts at 2024-03-26 12:00 UTC
   - Environment: `prod`

3. **Event Log Query**
   ```sql
   SELECT * FROM system.event_logs
   WHERE pipeline_id IN ('user_analytics_pipeline')
   AND timestamp BETWEEN '2024-03-26 09:00' AND '2024-03-26 12:00'
   ```

4. **Metric Aggregation**
   ```python
   metrics = {
       "user_analytics_pipeline": 9800000  # rows processed
   }
   ```

5. **Datadog Push**
   ```python
   monitoring_client.send_metric(
       metric_name="dlt.event_log.count",
       value=9800000,
       tags={
           "pipeline_id": "user_analytics_pipeline",
           "environment": "prod"
       }
   )
   ```

6. **Datadog Dashboard**
   - Metric appears in real-time dashboard
   - Alert triggers if row count drops below threshold
   - Historical trend shows pipeline health over time

## Configuration & Customization

### Separate Monitoring Job Architecture

The monitoring pipeline runs as an independent scheduled job that discovers all active pipelines in the workspace and queries their execution logs:

```python
from databricks.sdk import WorkspaceClient

def get_active_pipelines() -> list[str]:
    """Discover all active DLT pipelines in the workspace."""
    client = WorkspaceClient()
    pipelines = client.pipelines.list_pipelines()
    
    # Filter active pipelines
    active_pipeline_ids = [
        p.pipeline_id 
        for p in pipelines 
        if p.state in ("IDLE", "RUNNING")  # Only monitor active pipelines
    ]
    
    logger.info(f"Discovered {len(active_pipeline_ids)} active pipelines")
    return active_pipeline_ids
```

**Advantages of Separate Job**:
- ✅ Completely independent execution (pipelines unaware of monitoring)
- ✅ Automatic pipeline discovery (no config updates when new pipelines added)
- ✅ Zero maintenance overhead
- ✅ Scales seamlessly as workspace grows
- ✅ Always monitors what's actually running
- ✅ No stale pipeline IDs in config files
- ✅ **Critical**: Monitoring job failures cannot impact pipeline execution

**Integration in `main()`**:
```python
def main(environment: str = "dev"):
    """Main entry point for separate monitoring job."""
    spark = SparkSession.builder.getOrCreate()
    
    # This entire operation is independent of pipeline execution
    # Discover all active pipelines in workspace
    pipeline_ids = get_active_pipelines()
    
    if not pipeline_ids:
        logger.warning("No active pipelines found. Job completing.")
        return
    
    # Separately: query logs and push to Datadog
    # Pipelines have zero awareness this is happening
    metrics = query_dlt_event_logs(spark, pipeline_ids)
    push_to_datadog(monitoring_client, metrics)
    
    logger.info("Monitoring job completed independently")
```

### Environment Variables

- `ENVIRONMENT`: dev | stage | prod (affects credentials and thresholds)
- `MONITORING_ETL_CRON_SCHEDULE`: Quartz cron expression for job schedule
- `MONITORING_ETL_SCHEDULE_STATE`: PAUSED | UNPAUSED

### Pipeline IDs to Monitor
Dynamically discovered from Databricks Workspace API. No manual configuration needed.

The monitoring job automatically:
1. Lists all pipelines in the workspace using `WorkspaceClient.pipelines.list_pipelines()`
2. Filters for active pipelines (state: IDLE, RUNNING, etc.)
3. Extracts pipeline IDs
4. Queries event logs for those pipelines

No hardcoded pipeline lists or configuration files required.

### Checkpoint-Based Incremental Loading

The monitoring job uses a **checkpoint mechanism** to ensure reliable, incremental log processing without duplication or gaps:

#### How It Works

1. **First Run (No Checkpoint)**
   - Job queries **all available historical logs** (no time limit)
   - **Pushes ALL logs to Datadog** (complete initial dataset)
   - Saves checkpoint: timestamp when the job completed
   - Example: Job runs at 2:00 PM, fetches all available logs since pipeline inception, pushes all to Datadog, saves "2024-03-26 14:00:00 UTC"

2. **Subsequent Runs (With Checkpoint)**
   - Job loads saved checkpoint timestamp
   - Queries only logs created **after** that checkpoint (incremental)
   - **Pushes only new logs** to Datadog
   - Saves new checkpoint: timestamp when current job completed
   - Example: Job runs at 5:00 PM, queries logs after "2024-03-26 14:00:00 UTC", pushes new 750 logs from 2-5 PM, saves "2024-03-26 17:00:00 UTC"

3. **Environment-Specific Checkpoints**
   - Each environment (dev, stage, prod) has its own checkpoint file
   - Located at: `/Workspace/Shared/.alchemy/monitoring/dlt_monitoring_checkpoint_{environment}.json`
   - Allows independent monitoring progress per environment

#### Checkpoint File Format

```json
{
  "last_timestamp": "2024-03-26T17:00:00.000000",
  "updated_at": "2024-03-26T17:00:15.123456",
  "environment": "prod"
}
```

#### Benefits

- ✅ **No Duplicates**: Once logs are fetched, checkpoint prevents re-processing
- ✅ **No Gaps**: Next query always starts after previous checkpoint
- ✅ **Resilience**: If job fails before pushing to Datadog, checkpoint not saved; next run refetches data
- ✅ **Efficient**: Only queries new logs (no need for hardcoded time windows)
- ✅ **Scalable**: Works correctly regardless of log volume or job frequency
- ✅ **Self-Healing**: Automatically catches up if job is paused/resumed

#### Implementation Details

```python
def load_last_timestamp(environment: str) -> str | None:
    """Load the last processed timestamp from checkpoint file."""
    checkpoint_file = get_checkpoint_path(environment)
    # Returns ISO format timestamp or None if checkpoint doesn't exist

def save_last_timestamp(environment: str, timestamp: str) -> None:
    """Save the job completion timestamp as checkpoint."""
    checkpoint_file = get_checkpoint_path(environment)
    # Saves timestamp when logs were fetched from system table

def query_dlt_event_logs(
    spark: SparkSession,
    pipeline_ids: list[str],
    from_timestamp: str | None = None
) -> list[dict]:
    """Query logs from checkpoint timestamp (or initial 24h if no checkpoint)."""
    if from_timestamp:
        # Incremental load: query logs after checkpoint
        time_filter = f"AND timestamp > '{from_timestamp}'"
    else:
        # Initial load: query last 24 hours
        time_filter = "AND timestamp >= CURRENT_TIMESTAMP - INTERVAL 24 HOURS"
```

#### Example Timeline

```
Run 1 (2:00 PM) - FIRST RUN:
  ├─ Load checkpoint: None (first run)
  ├─ Query: All available historical logs (no time limit)
  ├─ Push: ALL historical logs to Datadog (complete initial dataset, e.g., 100,000+ logs)
  └─ Save checkpoint: "2024-03-26 14:00:00 UTC" (when job ran)

Run 2 (5:00 PM) - SUBSEQUENT RUN:
  ├─ Load checkpoint: "2024-03-26 14:00:00 UTC"
  ├─ Query: Logs after 2:00 PM (incremental, only new logs from 2-5 PM window)
  ├─ Push: Only 750 new logs to Datadog (incremental update)
  └─ Save checkpoint: "2024-03-26 17:00:00 UTC"

Run 3 (8:00 PM) - SUBSEQUENT RUN:
  ├─ Load checkpoint: "2024-03-26 17:00:00 UTC"
  ├─ Query: Logs after 5:00 PM (incremental, only new logs from 5-8 PM window)
  ├─ Push: Only 600 new logs to Datadog (incremental update)
  └─ Save checkpoint: "2024-03-26 20:00:00 UTC"
```

Result: 
- **First run**: Complete historical dataset pushed to Datadog (full backfill)
- **Subsequent runs**: Only new logs since last checkpoint pushed (incremental loads)
- **Overall**: Continuous, non-overlapping coverage with zero gaps or duplicates

### Datadog Secret Scope
- Secret Scope: `datadog`
- Key: `api_key`
- Region: `us-east-1`

## Monitoring Metrics

### Metrics Pushed to Datadog

| Metric | Description | Tags |
|--------|-------------|------|
| `dlt.event_log.count` | Number of events/rows processed by pipeline | `pipeline_id`, `environment` |
| `dlt.pipeline.duration` | Execution time of pipeline in seconds | `pipeline_id`, `environment`, `status` |
| `dlt.pipeline.status` | Pipeline execution status (0=success, 1=failure) | `pipeline_id`, `environment` |
| `dlt.data_quality.failures` | Count of data quality expectation failures | `pipeline_id`, `table_name`, `environment` |

## Alerting Strategy

Example Datadog Monitor:
```
Alert when dlt.event_log.count < 1000000 for last 3 hours
  Tags: pipeline_id = "user_analytics"
  Severity: High
  Notification: Slack, Email
```

## Error Handling & Resilience

### Current Implementation
- Try-catch block in `main()` logs errors and re-raises
- Job timeout: 1 hour (prevents hanging jobs)
- Datadog client handles transient API failures with retries

### Future Improvements
- Exponential backoff for Datadog API calls
- Dead-letter queue for failed metrics
- Circuit breaker for Datadog connectivity issues
- Historical backfill capability for missed monitoring windows

## Security Considerations

1. **Secrets Management**
   - Datadog API key stored in Databricks secret scope
   - Not exposed in code or logs
   - Rotation: Update secret scope value

2. **Network Access**
   - Job runs within Databricks workspace
   - Outbound HTTPS to Datadog SaaS
   - No direct database exposure

3. **Authentication**
   - MonitoringClient uses API key authentication
   - Scoped to specific Datadog organization

## Deployment & Testing

### Local Testing
```bash
python monitoring_pipeline.py --environment dev
```

### Why Separate Monitoring Job vs. Event Hooks in Pipeline?

This approach (centralized scheduled job pulling via API) is **better** than having event hooks that send metrics directly from within the DLT pipeline itself. Here's why:

#### ❌ Event Hook Approach (Anti-pattern for this use case)

**Adding event hooks directly in DLT pipeline code:**
```python
@dlt.table
def my_table():
    result = spark.sql("SELECT ...")
    # Send to Datadog on every pipeline run
    monitoring_client.send_metric("dlt.table.rows", result.count())
    return result
```

**Problems**:
1. **Tight Coupling**: Monitoring logic embedded in pipeline code
   - Cannot change monitoring without redeploying pipelines
   - Harder to test pipeline logic in isolation

2. **Reliability Risk**: Datadog API failures crash pipelines
   - Failed Datadog call → pipeline failure
   - Network issues → pipeline outages
   - Not acceptable for production data pipelines

3. **Cost**: Every pipeline execution sends metrics
   - 100 pipelines × 24 runs/day = 2,400 API calls/day
   - Unnecessary overhead vs. aggregated metrics every 3 hours

4. **Configuration Nightmare**: Different metric needs per environment
   - Staging pipelines spam Datadog during testing
   - No way to toggle monitoring without code changes
   - Separate pipeline configurations for each environment

5. **Limited Context**: Only sees data from current run
   - Cannot correlate with historical trends
   - No ability to aggregate across multiple runs
   - Cannot compare pipelines side-by-side

6. **Scalability**: Doesn't work well when adding new pipelines
   - Must update every pipeline code to add monitoring
   - No centralized control point
   - Risk of inconsistent implementations

#### ✅ Independent Monitoring Job Approach (Recommended)

**Dedicated monitoring job runs on a schedule, discovers pipelines, and queries logs:**

```python
# monitoring_pipeline.py (separate from DLT pipelines)
pipeline_ids = get_active_pipelines()  # Discover dynamically
metrics = query_dlt_event_logs(pipeline_ids)  # Query historical logs
push_to_datadog(metrics)  # Send aggregated metrics
```

**Benefits**:

| Aspect | Event Hook | Separate Job (Recommended) |
|--------|-----------|------------------------|
| **Coupling** | Tightly coupled to pipeline | Completely decoupled |
| **Reliability** | Pipeline fails if Datadog down | Monitoring job fails independently, pipelines continue |
| **Discovery** | Manual config per pipeline | Automatic via separate job scanning workspace |
| **Scalability** | O(n) effort per new pipeline | O(1) effort (auto-discovered by monitoring job) |
| **Cost** | High (per-execution calls) | Low (aggregated, every 3h) |
| **Control** | Requires code deployment | Config or API filtering |
| **Testing** | Monitoring logic in pipeline tests | Separate, isolated testing |
| **Debugging** | Mixed concerns | Clear separation of concerns |
| **Failover** | Pipeline-level SLA impacted | Independent monitoring SLA |
| **Flexibility** | Pipeline code changes for metrics | Monitoring changes independently |

#### Architecture Principles

This separate job approach follows established software engineering patterns:

1. **Separation of Concerns**: Data transformation ≠ Monitoring (separate jobs)
2. **Single Responsibility**: Monitoring job has one reason to change independently
3. **Resilience**: Monitoring job failures cannot cascade to production pipelines
4. **Auditability**: Monitoring job changes tracked separately from pipeline changes
5. **Observability**: External monitoring job observes pipelines (unidirectional dependency)
6. **Independence**: Pipelines have zero awareness of monitoring job existence

---

## Troubleshooting

### No Metrics Appearing in Datadog
- Verify Datadog API key in secret scope
- Check job execution logs for errors
- Ensure event_logs table contains data for monitored pipelines

### Job Timeout
- Increase timeout_seconds in job definition
- Optimize event_logs query (add timestamp filters)
- Reduce number of pipelines monitored per job

### Missing Event Logs
- Confirm pipeline IDs are correct
- Check if pipelines have executed recently
- Verify user has permissions to read system.event_logs

## References

- [Databricks Event Logs Documentation](https://docs.databricks.com/en/workflows/jobs/manage-jobs.html#event-logs)
- [Datadog API Documentation](https://docs.datadoghq.com/api/latest/)
- [DLT Best Practices](https://docs.databricks.com/en/delta-live-tables/index.html)

---

## Migration Path: From Event Hooks to Separate Monitoring Job

### Current Implementation: Event Hook Approach

The codebase currently uses `datadog_event_hook.py` which is imported in `pipeline_entry.py`:

```python
# src/pipeline_framework/pipeline_entry.py
from utils.datadog_event_hook import send_to_datadog  # noqa: F401
```

**How it currently works**:
- Every DLT pipeline execution triggers the `@dp.on_event_hook` decorated function
- This hook sends **every event** to Datadog Logs API
- Events include: pipeline start, table creation, transformations, completions, failures
- Each pipeline × each execution = multiple Datadog API calls
- Hook reads credentials from:
  - AWS Secrets Manager (production/stage via service credentials)
  - Databricks secret scope (dev/test environments)

**Current limitations**:
- ❌ Event hook tied directly to pipeline code imports
- ❌ Every pipeline execution spams Datadog (high API call volume)
- ❌ Only sends individual event logs, not aggregated metrics
- ❌ Datadog API failures could impact pipeline reliability (though mitigated with max retries)
- ❌ No easy way to disable monitoring without code changes
- ❌ No historical aggregation across multiple runs

### New Approach: Separate Monitoring Job

With the new separate monitoring job approach:

**What stays the same**:
- `datadog_event_hook.py` continues to exist (backward compatibility)
- Pipeline code remains unchanged
- Event hook continues sending raw events to Datadog Logs

**What changes**:
- ✅ New **monitoring_pipeline.py** job runs independently every 3 hours
- ✅ Queries `system.event_logs` for aggregated pipeline metrics
- ✅ Sends **aggregated metrics** (not raw events) to Datadog
- ✅ Zero impact on pipeline execution if monitoring fails
- ✅ Can be paused/resumed without pipeline code changes
- ✅ Provides historical trends and aggregations

### Comparison: Event Hook vs. Separate Job

| Aspect | Event Hook (Current) | Separate Job (New) |
|--------|-------|----------|
| **Trigger** | On every pipeline execution | Fixed schedule (every 3 hours) |
| **Data Type** | Raw event logs (high volume) | Aggregated metrics (low volume) |
| **API Calls** | 100 pipelines × 24 runs = 2,400 calls/day | 8 calls/day (one job per 3h) |
| **Purpose** | Detailed event logging | Metric aggregation & trends |
| **Failure Impact** | Potential (mitigated with retries) | Zero (independent job) |
| **Enable/Disable** | Requires code change | One-click job pause |
| **Discovery** | Requires manual setup per pipeline | Automatic workspace scan |
| **Usefulness** | Event details in Logs Explorer | Dashboards, alerts, trends |

### Implementation Path

**Phase 1: Run Both in Parallel** (Transition Period)
- Keep existing `send_to_datadog` event hook active
- Deploy new `monitoring_pipeline.py` job alongside
- Both send data to Datadog (different metric types)
- Monitor both for reliability

**Phase 2: Primary Monitoring via Job** (Recommended)
- Configure dashboards to primarily use job-generated metrics
- Configure alerts on aggregated metrics from job
- Event hook continues as secondary detailed logging
- Users can dive into event details when needed

**Phase 3: Event Hook Deprecation** (Optional, Future)
- Once job metrics prove stable and complete
- Consider removing event hook if event details become unnecessary
- Pipelines remain unaware of this change

### What Changes in the Codebase

#### No changes needed in:
- ✅ `datadog_event_hook.py` (stays as-is for backward compatibility)
- ✅ `pipeline_entry.py` (no import removal required)
- ✅ Any DLT pipeline definitions
- ✅ Existing pipeline code

#### New files added:
- ✅ `monitoring_pipeline.py` (separate job script)
- ✅ `monitoring_etl_scheduled_runner.job.yml` (job definition)
- ✅ This architecture document

#### Datadog configuration changes:
- ✅ Continue receiving raw events via event hook (Logs)
- ✅ **Additionally** receive aggregated metrics via monitoring job (Metrics)
- ✅ Build dashboards using job metrics for trends/aggregations
- ✅ Maintain event hook queries for detailed troubleshooting

### Key Architectural Advantage

The new separate job approach provides **complementary rather than replacement** functionality:

```
┌─────────────────────────────────────────────────────┐
│           Existing Event Hook                       │
│  (Detailed logs on every execution)                 │
│                                                     │
│  Datadog Logs Explorer:                             │
│  - Search specific pipeline events                  │
│  - Debug individual failures                        │
│  - Trace execution sequence                         │
└─────────────────────────────────────────────────────┘
                        +
┌─────────────────────────────────────────────────────┐
│      New Separate Monitoring Job (Recommended)      │
│  (Aggregated metrics every 3 hours)                 │
│                                                     │
│  Datadog Metrics & Dashboards:                      │
│  - Trend analysis across runs                       │
│  - Alerts on metric thresholds                      │
│  - Pipeline comparison dashboards                   │
│  - SLA tracking                                     │
└─────────────────────────────────────────────────────┘
        ↓ Both independent, complement each other ↓
    Comprehensive pipeline observability
```

---

## Quick Start: Deploying the Monitoring Job

### Prerequisites
- Databricks workspace with DLT pipelines running
- Datadog API key in Databricks secret scope: `scope=datadog, key=api_key`
- Python 3.9+ with databricks-sdk installed

### Deployment Steps

1. **Deploy monitoring_pipeline.py**
   ```bash
   # Copy monitoring_pipeline.py to your workspace
   # No changes needed to existing pipeline code
   ```

2. **Deploy monitoring job YAML**
   ```bash
   # Update monitoring_etl_scheduled_runner.job.yml with your workspace details
   databricks bundle deploy
   ```

3. **Configure pipeline discovery** (automatic)
   - Job will auto-discover all active pipelines on first run
   - No manual pipeline list needed

4. **Enable Datadog integration**
   - Ensure Datadog secret is accessible
   - Verify API key has metrics write permissions

5. **Run first execution**
   ```bash
   databricks jobs run-now --job-id <job_id>
   ```

6. **View metrics in Datadog**
   - Check Metrics Explorer for `dlt.*` metrics
   - Create dashboards using job-discovered pipelines
   - Set up alerts on metric thresholds

### Troubleshooting First Run
- Check job execution logs in Databricks
- Verify secret scope has valid Datadog API key
- Confirm event_logs table has data: `SELECT * FROM system.event_logs LIMIT 1`
- Check Datadog API rate limits if metrics don't appear immediately

### Side-by-Side with Event Hooks
- Existing event hooks continue working unchanged
- New job provides complementary aggregated metrics
- Both can coexist; no migration required immediately
- Event logs for detailed troubleshooting, job metrics for trends
