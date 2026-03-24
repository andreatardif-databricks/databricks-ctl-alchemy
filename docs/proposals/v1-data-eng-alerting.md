# V1 Data Engineering Alerting - Tech Proposal

## Goal

Alert the DE on-call (interruptible) engineer when data in the lake goes stale — whether caused by pipeline failures, infrastructure issues, or anything in between.

**Channels:**
- **Slack:** `#build-data-alerts` (visible to whole team)
- **Email:** DE on-call rotation

Each alert message includes the **workspace name** (e.g. `ctl-prod`, `ctl-preprod`) so prod alerts are easily distinguishable from other environments in the shared `#build-data-alerts` channel.

**Priority:** All DE-owned infra is P2 or lower (1 business day response).

---

## Design Principles

1. **Monitor the output, not the plumbing.** A single freshness check on a table catches every possible upstream failure — DMS down, Redpanda stalled, pipeline bug, infra outage. One pattern, infinite coverage.
2. **Add infrastructure alerts only as early-warning signals.** These fire faster than freshness checks and help the on-call engineer start diagnosing before data actually goes stale. Kept to bare-minimum binary signals (up/down).
3. **Config-driven, not code-driven.** Adding a new table or source should be a YAML/Terraform change, not a new monitor or job.

---

## Architecture

```
┌─────────────────────────────────────────────────────────┐
│  Layer 1: Data Freshness (safety net — catches everything) │
│                                                           │
│  For every table that matters:                            │
│    lag_hours = now() - max(freshness_column)              │
│    → push data_platform.dq.freshness_hours to Datadog    │
│    → Datadog monitor alerts when lag > threshold          │
│                                                           │
│  One metric, one pattern. Scales to N tables via config.  │
└─────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────┐
│  Layer 2: Infrastructure Early Warning (fast detection)   │
│                                                           │
│  Binary signals — is this thing running or not?           │
│    • DMS task failed/stopped                              │
│    • Redpanda: no new files in S3 ingest bucket           │
│    • Alchemy DLT pipeline failure event                   │
│                                                           │
│  Fires faster than freshness checks. Helps root-cause.   │
└─────────────────────────────────────────────────────────┘

         Both layers → #build-data-alerts + Email
```

---

## Prerequisites

### Slack Webhook

Wakanda's job module retrieves a webhook from `DATABRICKS_TERRAFORM_CONFIGURATION` AWS secret (`build_data_slack_webhook_url`). Verify this posts to `#build-data-alerts`. If not, create a new incoming webhook and update the secret.

---

## Layer 1: Unified Data Freshness

### How It Works Today (Wakanda)

Wakanda already has a battle-tested freshness pattern:

1. **Scheduled Spark job** (`dq_freshness_job.py`) runs every few hours
2. For each table: reads `max(freshness_column)`, calculates `lag_hours = now() - max_timestamp`
3. Pushes `data_platform.dq.freshness_hours` metric to Datadog with tags (`table_name`, `layer`, `table_tier`, `job_name`)
4. **Datadog monitor** alerts when `freshness_hours > threshold` (default: 100h critical, 70h warning)
5. All config-driven via YAML (tables, columns, tiers) and Terraform (monitor thresholds, notification targets)

**This pattern already covers:** PlatformDB (tier 1 + tier 2), Salesforce, Alchemer — across landing, transformation, and s3-raw-full layers.

### What Needs to Change

#### A. Extend to Alchemy Tables (Bronze + Silver)

Alchemy tables (ChimeraDB, Salesforce, Alchemer in the new DLT pipeline) are **not covered** by freshness monitoring today. The simplest fix:

**Create a new scheduled Databricks job** that runs the same `FreshnessJob` class against Alchemy's Unity Catalog tables. No new code needed — just config:

```yaml
# New job config for Alchemy freshness
dq_freshness_chimeradb_bronze_job:
  app_name: dq_freshness_chimeradb_bronze_job
  job_input:
    datadog_api_key_config:
      <<: *datadog_api_key
    schemas_for_processing:
      - ctl_prod_bronze.chimeradb
    freshness_column: load_timestamp
  operational_monitoring:
    labels:
      <<: *OM_global_labels
      job_name: dq_freshness_chimeradb_bronze_job
      stage: data_quality

dq_freshness_chimeradb_silver_job:
  app_name: dq_freshness_chimeradb_silver_job
  job_input:
    datadog_api_key_config:
      <<: *datadog_api_key
    schemas_for_processing:
      - ctl_prod_silver.chimeradb
    freshness_column: load_timestamp
  operational_monitoring:
    labels:
      <<: *OM_global_labels
      job_name: dq_freshness_chimeradb_silver_job
      stage: data_quality
```

**Terraform:** Add entries to the `jobs_monitoring` list in the ctl-prod data-freshness terragrunt config:

```hcl
# Add to provisioning/workspaces/ctl-prod/monitoring/data-freshness/terragrunt.hcl
jobs_monitoring = [
  # ... existing Wakanda monitors ...

  # Alchemy Bronze
  {
    name         = "dq_freshness_chimeradb_bronze_job",
    display_name = "chimeradb_bronze-all_tables",
    tags         = "stage:data_quality,layer:bronze"
  },
  # Alchemy Silver
  {
    name         = "dq_freshness_chimeradb_silver_job",
    display_name = "chimeradb_silver-all_tables",
    tags         = "stage:data_quality,layer:silver"
  },
]
```

#### B. Route All Freshness Monitors to the Right Channels

Update the Wakanda `datadog-monitoring` data-freshness module:
- Add `@slack-build-data-alerts` to notification targets
- Ensure all alert messages include the workspace name tag for environment identification

#### C. Tune Thresholds

The current default threshold is **100 hours** — that's over 4 days. For V1, consider tightening for critical tables:

| Source | Layer | Suggested Critical Threshold |
|--------|-------|------------------------------|
| PlatformDB Tier 1 | Landing | 8h (runs every 4h) |
| PlatformDB Tier 2 | Landing | 24h |
| ChimeraDB (Alchemy) | Bronze | 4h (continuous pipeline) |
| ChimeraDB (Alchemy) | Silver | 6h |
| Salesforce | Landing | 24h |
| Alchemer | Landing | 48h |

These can be tuned per-job via the existing `threshold_freshness_hours` Terraform variable.

#### D. Add "Job Didn't Run" Monitor

Freshness checks themselves are jobs — if they don't run, you're blind. Add one Datadog "no data" monitor:

```
If no data_platform.dq.freshness_hours metric is received for any job in 12 hours → alert
```

This is a single monitor that covers all freshness jobs.

---

## Layer 2: Infrastructure Early Warning

Thin, binary alerts that fire fast. One per infrastructure component.

### DMS (PlatformDB Full-Load Refresh)

DMS runs scheduled full-load refreshes (not CDC). If a task fails, PlatformDB tables go stale at the next expected refresh.

```hcl
resource "datadog_monitor" "dms_task_failure" {
  name  = "DMS Full Load Task Failed - ${var.env}"
  type  = "query alert"
  query = "max(last_30m):max:aws.dms.full_load_throughput_rows_target{replicationinstanceidentifier:${var.replication_instance_id}} < 1"

  message = <<-EOT
    **DMS full-load task is not replicating rows.**

    **Workspace:** ${var.env}
    **Instance:** ${var.replication_instance_id}

    **Actions:**
    1. Check DMS task status in AWS Console
    2. Review task logs in CloudWatch (dms-tasks-*)
    3. Check source Aurora connectivity
    4. Restart: `aws dms start-replication-task --start-replication-task-type reload-target`

    Alerting: @slack-build-data-alerts
    EOT

  on_missing_data = "show_and_notify_no_data"
  tags = ["project:data-platform", "service:dms", "env:${var.env}"]
}
```

**Where:** `terraform-root-module` → new `terraform/common/datadog-data-platform-monitors/`

### Redpanda (ChimeraDB CDC → S3)

Monitor the output: if no new files land in the S3 ingest bucket, the CDC pipeline is down.

```hcl
resource "datadog_monitor" "redpanda_s3_staleness" {
  name  = "Redpanda CDC - No New Data in S3 Ingest Bucket"
  type  = "query alert"
  query = "max(last_2h):diff(max:aws.s3.number_of_objects{bucketname:hermes-preprod-us-east-1-ctl-prod-redpanda-ingest-raw}) <= 0"

  message = <<-EOT
    **No new CDC data from Redpanda in the last 2 hours.**

    **Workspace:** prod

    Redpanda Connect pipeline may be down or lagging.

    **Actions:**
    1. Check Redpanda Cloud console for connector health
    2. Verify replication slot: `SELECT * FROM pg_replication_slots WHERE slot_name = 'redpanda_cdc_rw';`
    3. Check VPC peering between Chimera and Redpanda
    4. Verify S3 bucket permissions

    Alerting: @slack-build-data-alerts
    EOT

  on_missing_data = "show_and_notify_no_data"
  tags = ["project:data-platform", "service:redpanda", "env:prod"]
}
```

**Where:** Same `datadog-data-platform-monitors` module.

### Alchemy DLT Pipeline Failure

The Alchemy event hook (`datadog_event_hook.py`) already sends DLT lifecycle events to Datadog logs. Create a log-based monitor:

```hcl
resource "datadog_monitor" "alchemy_dlt_failure" {
  name  = "Alchemy DLT Pipeline Failed"
  type  = "log alert"
  query = "logs(\"service:Alchemy status:error OR @event_type:FAILED\").index(\"*\").rollup(\"count\").last(\"15m\") > 0"

  message = <<-EOT
    **Alchemy DLT pipeline failed.**

    **Workspace:** prod

    **Actions:**
    1. Check Databricks DLT pipeline UI for error details
    2. Review pipeline event logs in Datadog
    3. Check Auto Loader checkpoint health
    4. Verify source S3 bucket has new data

    Alerting: @slack-build-data-alerts
    EOT

  tags = ["project:data-platform", "service:alchemy", "env:prod"]
}
```

**Where:** Same `datadog-data-platform-monitors` module.

### Wakanda Job Failures

Already covered — Databricks email + Slack webhook notifications fire on job failure. Just ensure they route to `#build-data-alerts`.

---

## Summary

| What | Where | Type |
|------|-------|------|
| **Slack webhook → #build-data-alerts** | AWS Secrets Manager | Prerequisite |
| **Alchemy freshness jobs** (Bronze + Silver) | Wakanda job configs + Terraform | Layer 1 |
| **Tune freshness thresholds** | Wakanda Terraform (terragrunt) | Layer 1 |
| **Route freshness monitors to Slack** | Wakanda datadog-monitoring module | Layer 1 |
| **"Freshness job didn't run" monitor** | Wakanda datadog-monitoring module | Layer 1 |
| **DMS task failure monitor** | `terraform-root-module` (Datadog) | Layer 2 |
| **Redpanda S3 staleness monitor** | `terraform-root-module` (Datadog) | Layer 2 |
| **Alchemy DLT failure monitor** | `terraform-root-module` (Datadog) | Layer 2 |

---

## What V1 Does NOT Cover (Future)

- **Priority-based alert routing** — assign severity levels (P1/P2/P3) to individual monitors and route them to different channels or escalation paths (e.g. P1 → PagerDuty + Slack, P2 → Slack only, P3 → email digest)
- PagerDuty integration and escalation policies
- SLO definitions and SLO-based alerting
- Data quality assertions in production (row-level checks)
- Record count anomaly detection (volume drops)
- Redpanda native metrics (consumer lag, broker health)
- Infrastructure alerts (compute health, AWS outages)
- Error rate dashboards for system stability
