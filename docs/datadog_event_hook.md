# Datadog Event Hook for DLT Pipelines

The repository includes a small helper in `src/utils/datadog_event_hook.py`:

```python
@dp.on_event_hook(max_allowable_consecutive_failures=None)
def send_to_datadog(event: dict):
    ...
```

Importing this module anywhere in a Delta Live Tables job (for example, from
`pipeline_entry.py`) registers the hook.  After registration every event
emitted by the DLT runtime is forwarded as a log message to Datadog, giving
full visibility into pipeline start/stop, job/task progress, failures, etc.

## Usage

Any pipeline that runs the framework code automatically registers the hook;
no explicit configuration is required beyond ensuring the module is imported.
The hook uses a Datadog API key stored in the `datadog` secret scope and
sends messages to `https://http-intake.logs.datadoghq.com/api/v2/logs`.

Metric‑style monitoring (records written, duration, success/failed) is
implemented separately under `src/pipeline_framework/monitoring` and is
opt‑in via the unified YAML config.

## Limitations: Lakeflow Connect / Managed Ingestions

**Important:** the hook only works when *your code* executes inside a DLT
pipeline.  The Salesforce bronze job is a _managed Lakeflow Connect ingestion_
created via the `ingestion_definition` block in
`pipelines/salesforce/pipelines.yml`.  That job is executed entirely by the
Databricks service with no notebook or Python driver.  Consequently:

* nothing from this repository is imported when the lightning pipeline runs
* `@dp.on_event_hook` is never registered
* `send_to_datadog` is never called

There is **no way** to attach the hook to a Lakeflow Connect pipeline from
within the repo; it simply isn't part of the execution context.

### Alternatives for Salesforce Bronze Ingest

If you need metrics or alerts for the Salesforce bronze pipeline, consider one
of the following workarounds:

1. **Audit/metric logs** – enable the Databricks workspace audit log or use the
   built-in Datadog integration to ingest pipeline/job metrics from the
   control plane.  These include run status and row counts.
2. **API wrapper** – execute the Lakeflow pipeline programmatically from a
   notebook or job you control, and import `send_to_datadog` there so you can
   emit custom events before/after the API call.
3. **Table watcher** – run a separate pipeline that queries the Bronze table(s)
   on a schedule and sends its own metrics via `OperationalMetric`.

## Summary

- `send_to_datadog` gives real‑time DLT event logging for pipelines that load
  the framework code (Silver, other custom pipelines).
- It cannot run inside service‑managed Lakeflow Connect jobs such as the
  Salesforce bronze pipeline, because those jobs don’t execute this code.
- Use external logging or an orchestration wrapper if observability is needed
  for such managed ingestions.
