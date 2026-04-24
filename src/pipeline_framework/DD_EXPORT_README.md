# Datadog Event Export DLT Pipeline

## Overview

The `dd_export.py` module implements a **dynamic, real-time monitoring solution** that discovers all DLT pipeline event logs and exports them to Datadog. It automatically detects event log tables, unifies their streams, and pushes events to Datadog in real-time micro-batches.

## Architecture

### High-Level Flow

```
DLT Pipelines
    ↓
Event Log Tables (log_<pipeline_name>)
    ↓
Dynamic Table Discovery (SHOW TABLES)
    ↓
Stream Union (in route_to_datadog)
    ↓
foreach_batch_sink (datadog_sink)
    ↓
Datadog API
```

**Key Design Decision**: No intermediate DLT table is created. Discovery and streaming happen directly within the `route_to_datadog()` function, which feeds the `datadog_sink`.

## Key Components

### 1. Dynamic Table Discovery & Stream Union (`route_to_datadog()`)

**Purpose**: Discovers all event log tables dynamically and streams directly to Datadog sink.

**How it works**:
- Queries `SHOW TABLES IN {catalog}.{schema}` to list all tables in the `monitoring_logs` schema
- Filters tables starting with `log_` prefix (DLT event log naming convention)
- Creates individual streaming DataFrames for each discovered table using SQL `STREAM()` function
- Unions all streams into a single unified stream (no intermediate table)
- Returns the unified stream to `@dlt.append_flow(target="datadog_sink")`

**Key Features**:
- **Dynamic**: Automatically picks up new pipelines as they publish events
- **No intermediate table**: Reduces latency and storage overhead
- **No hardcoding**: Table names are discovered at runtime
- **Handles special characters**: Uses backticks for table names with hyphens (e.g., `log_chimeradb-bronze-dlt-pipeline`)
- **Source tracking**: Adds `source_table` column to identify origin pipeline

```python
# Example discovery
SHOW TABLES IN ctl_dev_silver.monitoring_logs
→ log_pipeline_1
→ log_pipeline_2
→ log_chimeradb-bronze-dlt-pipeline

# Result: Union of all three streams, returned to datadog_sink
```

### 2. Stream Union Strategy

- Uses `unionByName()` with `allowMissingColumns=True` to safely merge streams with different schemas
- Adds `source_table` column via `lit()` to each row to track which pipeline it originated from
- Handles schema evolution gracefully (new fields added later won't break the pipeline)

### 3. Datadog Export Sink (`push_to_datadog()` & `datadog_sink`)

**Pattern**: `@dlt.foreach_batch_sink(name="datadog_sink")` with `@dlt.append_flow(target="datadog_sink")`

**How it works**:
1. `route_to_datadog()` discovers tables and returns unified stream
2. `@dlt.append_flow(target="datadog_sink")` routes this stream to the sink
3. DLT triggers `datadog_sink()` for every micro-batch from the unified stream
4. Receives a standard Batch DataFrame (not streaming)
5. Checks if batch is empty to avoid unnecessary processing
6. Calls `push_to_datadog_batch()` to transform and push to Datadog

**Micro-batch Processing**:
- Events are batched automatically by DLT (typically every 5-10 seconds)
- Each batch gets a unique `batch_id` for tracking and debugging
- Failed batches raise exceptions and are visible in pipeline logs
- Source pipeline is tracked via `source_table` column

### 4. Event Transformation (`push_to_datadog_batch()`)

**Converts each event row into Datadog-compatible JSON**:

```python
{
    "ddsource": "databricks",
    "service": "AlchemyTest",
    "env": "dev|stage|prod",
    "pipeline_id": "log_chimeradb-bronze-dlt-pipeline",
    "event_type": "INITIAL_SYNC_COMPLETE|ERROR|...",
    "message": "Human-readable event description",
    "timestamp": "2026-04-24T10:30:45.123Z",
    "details": [...],
    "tags": "custom_tags"
}
```

**Row Handling**:
- Converts PySpark Rows to dictionaries using `.asDict()`
- Uses `.get()` for safe access to optional fields
- Logs detailed errors for transformation failures

## Configuration

### Environment Variables (via Spark Config)

| Variable | Purpose | Example |
|----------|---------|---------|
| `bundle_env` | Current environment | `dev`, `stage`, `prod` |
| `datadog_secret_arn` | AWS Secrets Manager ARN for Datadog API key | `arn:aws:secretsmanager:us-east-1:...` |
| `aws_region` | AWS region for secrets retrieval | `us-east-1` |
| `service_credential_name` | Service credential name for auth | `datadog-service` |

### Datadog Credentials

Credentials are fetched from **Databricks Secret Scope**:
- **Scope**: `datadog`
- **Key**: `api-key`
- Fallback to AWS Secrets Manager via `MonitoringClient.from_secret_scope()`

## Error Handling & Observability

### Error Scenarios

| Error | Cause | Action |
|-------|-------|--------|
| No event log tables found | No pipelines configured with event_log | Pipeline fails with clear error message |
| Table discovery fails | Catalog/schema doesn't exist | Logged and fails the run |
| Stream creation fails | Table not readable or permissions issue | Raises exception with details |
| Transformation fails | Missing/malformed fields in event rows | Logged, batch processing raises exception |
| Datadog push fails | API errors, invalid credentials, network issues | Full error logged and exception raised |

## Event Log Storage Strategy

### Custom Catalog & Schema (vs System Tables)

**Design Decision**: Event logs are stored in a **custom user-accessible schema** rather than DLT system tables.

#### Storage Location

```
Catalog:  ctl_{env}_silver          (e.g., ctl_dev_silver, ctl_prod_silver)
Schema:   monitoring_logs
Tables:   log_{pipeline_name}       (e.g., log_chimeradb-bronze-dlt-pipeline)
```

#### Why Not System Tables?

| Aspect | Custom Schema | System Tables |
|--------|---------------|----------------|
| **Access** | Fully accessible via SQL | Read-only, limited querying |
| **Retention** | User-controlled (Delta table lifecycle) | Short-term only |
| **Analysis** | Can run complex analytics | Limited to metadata queries |
| **Integration** | Easy external tool integration | Restricted API access |
| **Cost** | Stored as Delta tables (managed) | Auto-cleaned by DLT |

#### Advantages of Custom Schema Approach

1. **Durability**: Events persist indefinitely (not auto-deleted)
2. **Queryability**: Full SQL support for analytics and debugging
3. **Extensibility**: Can add computed columns, indexes, etc.
4. **Integration**: External tools (Datadog, etc.) can access easily
5. **Auditability**: Complete historical record of all pipeline events

#### Logical Architecture

```
┌─────────────────────────────────────────────────────────┐
│                    DLT Pipeline                         │
│  (bronze-dlt-pipeline, customer-360, etc.)              │
└───────────────────┬─────────────────────────────────────┘
                    │ Publishes events to
                    ↓
┌─────────────────────────────────────────────────────────┐
│     ctl_{env}_silver.monitoring_logs (Custom Schema)     │
│                                                          │
│  ├── log_bronze-dlt-pipeline                            │
│  ├── log_customer-360-pipeline                          │
│  ├── log_chimeradb-bronze-dlt-pipeline                  │
│  └── ... (one table per pipeline)                       │
└───────────────────┬─────────────────────────────────────┘
                    │ Discovered & unified in
                    ↓
         ┌──────────────────────────┐
         │  route_to_datadog()      │ ← Discovers & unions
         │  (no intermediate table) │    (fed to datadog_sink)
         └──────────────┬───────────┘
                        │ Exported by
                        ↓
            ┌──────────────────────────┐
            │   Datadog                │ ← External Monitoring
            │   (Real-time dashboard)  │
            └──────────────────────────┘
```

#### Event Log Table Lifecycle

```sql
-- Event logs are created automatically by DLT
-- Example: After a pipeline named "chimeradb-bronze-dlt-pipeline" runs:

CREATE TABLE ctl_dev_silver.monitoring_logs.log_chimeradb-bronze-dlt-pipeline
USING DELTA
AS
-- Contains all events from that pipeline run
SELECT * FROM system.event_log
WHERE origin.pipeline_id = 'chimeradb-bronze-dlt-pipeline'

-- These tables are:
-- ✓ Persistent (survive pipeline reruns)
-- ✓ Queryable (can run SELECT, GROUP BY, JOIN)
-- ✓ Appendable (new events added as pipeline runs)
-- ✗ NOT auto-deleted (user manages retention)
```

#### Multi-Pipeline Aggregation

The `unified_event_logs` table in this pipeline aggregates logs from ALL pipelines:

```sql
-- Before: Logs scattered across multiple tables
SELECT * FROM ctl_dev_silver.monitoring_logs.log_pipeline_1
UNION ALL
SELECT * FROM ctl_dev_silver.monitoring_logs.log_pipeline_2
UNION ALL
SELECT * FROM ctl_dev_silver.monitoring_logs.log_pipeline_3

-- Now: Dynamically discovered and streamed without creating intermediate table
-- route_to_datadog() discovers and unions all tables
-- Results go directly to datadog_sink for Datadog export
```

#### Querying Event Logs

```sql
-- Find all errors across all pipelines from source tables
SELECT 
    table_name,
    event_type,
    message,
    timestamp,
    details
FROM ctl_dev_silver.monitoring_logs.unified_event_logs
WHERE event_type IN ('RUN_FAILURE', 'TASK_FAILURE')
  AND timestamp > CURRENT_TIMESTAMP - INTERVAL 24 HOURS
ORDER BY timestamp DESC

-- Pipeline health summary from individual tables
SELECT 
    'log_bronze_pipeline' as source_table,
    DATE(timestamp) as run_date,
    COUNT(*) as total_events,
    COUNTIF(event_type = 'RUN_FAILURE') as failures,
    COUNTIF(event_type = 'RUN_SUCCESS') as successes
FROM ctl_dev_silver.monitoring_logs.log_bronze_pipeline
GROUP BY run_date
ORDER BY run_date DESC
```

#### Storage & Cost Implications

- **Storage**: Events stored as Delta tables in your Databricks workspace
- **Cost**: Charged as normal table storage (cheaper than keeping in system tables)
- **Retention**: Configure based on business needs (not auto-managed)
- **Optimization**: DLT automatically optimizes Z-order on `timestamp` column

## Data Flow Example

```python
# 1. DLT pipeline writes events to event log
event_log_table: log_chimeradb-bronze-dlt-pipeline
├── event_type: "RUN_FAILURE"
├── message: "Bronze pipeline run failed"
├── timestamp: "2026-04-24T10:30:45Z"
├── pipeline_id: "chimeradb-bronze-dlt-pipeline"
└── details: {...error details...}

# 2. dd_export discovers and streams this table
route_to_datadog() discovers: log_chimeradb-bronze-dlt-pipeline
└── STREAM(`log_chimeradb-bronze-dlt-pipeline`)
    + withColumn("source_table", lit("log_chimeradb-bronze-dlt-pipeline"))

# 3. foreach_batch_sink processes micro-batches directly to Datadog
Batch 0: 25 events
→ datadog_sink receives batch
→ Transform to Datadog format
→ Push to Datadog API
→ Success: 25 events exported

Batch 1: 13 events
→ datadog_sink receives batch
→ Transform to Datadog format
→ Push to Datadog API
→ Success: 13 events exported
```

## Event Log Table Structure

DLT automatically creates event log tables with naming convention:

```
ctl_{env}_silver.monitoring_logs.log_{pipeline_name}
```

### Example Tables

- `ctl_dev_silver.monitoring_logs.log_bronze_pipeline`
- `ctl_stage_silver.monitoring_logs.log_chimeradb-bronze-dlt-pipeline`
- `ctl_prod_silver.monitoring_logs.log_customer_360_pipeline`

### Event Fields

Event log tables contain:
- `event_type`: Type of event (FLOW_DEFINITION, RUN_FAILURE, TASK_COMPLETION, etc.)
- `message`: Human-readable event description
- `timestamp`: When the event occurred
- `pipeline_id`: Which pipeline generated the event
- `details`: JSON-formatted event details
- `_datadog_tags`: Custom tags for Datadog filtering

## Data Flow Example

```python
# 1. DLT pipeline writes events to event log
event_log_table: log_chimeradb-bronze-dlt-pipeline
├── event_type: "RUN_FAILURE"
├── message: "Bronze pipeline run failed"
├── timestamp: "2026-04-24T10:30:45Z"
├── pipeline_id: "chimeradb-bronze-dlt-pipeline"
└── details: {...error details...}

# 2. dd_export discovers and streams this table
unified_event_logs (streaming)
└── Receives: All rows from log_chimeradb-bronze-dlt-pipeline
              + source_table: "log_chimeradb-bronze-dlt-pipeline"

# 3. foreach_batch_sink processes micro-batches
Batch 0: 25 events
→ Transform to Datadog format
→ Push to Datadog API
→ Success: 25 events exported

Batch 1: 13 events
→ Transform to Datadog format
→ Push to Datadog API
→ Success: 13 events exported
```

## Deployment & Running

### As DLT Pipeline

Deploy via Databricks Job Workflows:

```bash
databricks jobs run-now --job-id <job_id>
```

The pipeline will:
1. Run on schedule (e.g., every 30 minutes)
2. Discover new event log tables automatically
3. Push accumulated events to Datadog
4. Log all activity for debugging

### Prerequisites

1. **Event log tables exist**: At least one DLT pipeline configured with `event_log: true`
2. **Datadog API key**: Stored in Databricks secret scope `datadog` with key `api-key`
3. **MonitoringClient**: Available in `utils.monitoring.monitoring_client`
4. **Permissions**: User must have read access to event log tables

## Monitoring & Debugging

### Check Pipeline Status

```sql
-- View unified_event_logs table
SELECT * FROM ctl_dev_silver.monitoring_logs.unified_event_logs
WHERE timestamp > CURRENT_TIMESTAMP - INTERVAL 1 HOUR

-- Check data volume by source
SELECT source_table, COUNT(*) as event_count
FROM ctl_dev_silver.monitoring_logs.unified_event_logs
GROUP BY source_table
```

### Review Logs

1. **DLT Pipeline UI**: Check "Run Details" for execution logs
2. **Cluster Logs**: Driver and executor logs in Databricks
3. **Datadog**: Verify events are appearing in Datadog dashboard

### Common Issues

| Issue | Solution |
|-------|----------|
| No data in Datadog | Check Datadog API key and credentials in secret scope |
| "No event log tables found" | Ensure DLT pipelines have `event_log: true` configured |
| Table name parsing errors | Table names with hyphens require backticks (handled automatically) |
| Empty batches | Normal behavior when no events during batch interval |

## Performance Considerations

1. **Streaming**: Uses Delta streaming for efficient, incremental ingestion
2. **Micro-batching**: DLT automatically batches events (respects mini-batch interval)
3. **Schema Evolution**: `unionByName()` handles new fields gracefully
4. **Discovery**: Table discovery runs once at pipeline initialization, not per batch

## Related Files

- [MonitoringClient](../utils/monitoring/monitoring_client.py): Datadog API client
- [Databricks DLT Docs](https://docs.databricks.com/data-engineering/delta-live-tables/): Official DLT documentation
- [Datadog Events API](https://docs.datadoghq.com/api/latest/events/): Datadog API reference
