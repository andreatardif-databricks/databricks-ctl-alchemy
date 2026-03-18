# Monitoring Module (Datadog Log Intake)

This module provides a lightweight way to emit per-table operational metrics as **Datadog log entries**.

The goal is to allow pipelines to emit a consistent, flat JSON structure into Datadog Logs, where it can be filtered and queried easily via facets.

---

## Architecture Overview

### Key Components

- **`DatadogMetric` (`metric.py`)**
  - A simple dataclass representing the final payload keys (timestamp, service, env, workspace, table_name, duration, status).
  - `to_json()` produces a flat dict suitable for the Datadog log intake API.

- **`OperationalMetric` (`operational_metric.py`)**
  - A context manager that wraps a table run.
  - Records duration, success/failure status, and the table name.
  - Sends a single metric payload via `MonitoringClient` when `send_metrics()` is called.

- **`MonitoringClient` (`monitoring_client.py`)**
  - Sends a list of log dictionaries to Datadog Log Intake (`/api/v2/logs`).
  - Accepts a list of dicts, transforms them into the required structure, and retries transient failures.
  - Converts extra keys into a `details` list (formerly `tags`) to help with filtering.

---

## What Gets Sent to Datadog

A sample payload sent to Datadog looks like:

```json
{
  "ddsource": "databricks",
  "service": "Alchemy",
  "env": "dev",
  "workspace": "<workspace>",
  "table_name": "my_table",
  "duration": 1.23,
  "status": "success",
  "details": [
    "foo:bar",
    "something:else"
  ]
}
```

### Notes

- `workspace`, `service`, `env`, and `table_name` are top-level fields and can be used as Datadog facets.
- Additional metadata is stored under `details` as `key:value` strings.

---

## How to Use

### 1) Configure Monitoring Client

In your pipeline configuration, enable monitoring and provide the Datadog API key via either:

1. **Databricks secret scope** (common in external contractor  workspace)
2. **AWS Secrets Manager ARN** (preferred for higher environments)

The client prefers **AWS Secrets Manager** when `datadog_secret_arn` is provided; otherwise it falls back to the Databricks secret scope.

Example (Databricks secret scope):

```yaml
monitoring:
  enabled: true
  datadog_secret_scope: "datadog"
  datadog_secret_key: "api-key"
  labels:
    service: "Alchemy"
    env: "dev"
    workspace: "<workspace-id-or-url>"
```

Example (AWS Secrets Manager):

```yaml
monitoring:
  enabled: true
  datadog_secret_arn: "arn:aws:secretsmanager:us-east-1:123456789012:secret:datadog-api-key"
  datadog_aws_region: "us-east-1"
  datadog_service_credential_name: "my-uc-service-cred"  # optional
  labels:
    service: "Alchemy"
    env: "stage"
    workspace: "<workspace-id-or-url>"
```

### 2) Wrap table processing with `OperationalMetric`

```python
from pipeline_framework.monitoring.operational_metric import OperationalMetric

with OperationalMetric(
    table_name="my_table",
    labels={"service": "Alchemy", "env": "dev", "workspace": "my-workspace"},
    monitoring_client=monitoring_client,
) as metric:
    # run your table logic
    metric.register_processed_successfully()

metric.send_metrics()
```

### 3) Query in Datadog

Use the log explorer filters such as:

```
@service:Alchemy AND @table_name:my_table
```

And optionally filter by `@env`, `@workspace`, or `@details` values.

---

## Debugging & Validation

### Confirm payload is sent

- Set Datadog log level to DEBUG to print the payload.
- Check the Datadog Logs ingestion pipeline preview (Logs -> Configuration -> Pipelines -> Preview).

### Common gotchas

- **Missing workspace/labels**: Make sure `workspace` is provided via label or pipeline config.
- **Rejected logs**: A 400 response will include the reason; the client raises it so the pipeline fails fast.

---

## Extending

- Add additional standard fields to `DatadogMetric` (e.g., `pipeline_id`, `hostname`) and include them via the `labels` dict.
- Add derived tags under `details` by passing extra keys into `MonitoringClient.push_metrics()`.
