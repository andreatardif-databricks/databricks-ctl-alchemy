# CDC Smoke Tests

Post-deploy smoke tests that validate the Chimera CDC pipelines are healthy and producing correct data in a live Databricks environment.

---

## End-to-End Flow

```
databricks bundle deploy --target <env>
        │
        ▼
GitHub Actions: smoke-tests.yml
        │
        ├─ Authenticates to Databricks via AWS Secrets Manager
        │   (DATABRICKS_HOST + DATABRICKS_TOKEN)
        │
        ├─ Connects to Databricks using Databricks Connect (Spark session)
        │   and the Databricks SDK (WorkspaceClient)
        │
        ├─ Resolves environment context from DATABRICKS_WORKSPACE
        │   e.g. "ctl-stage" → catalog_prefix="ctl", bundle_env="stage",
        │                       affiliate_suffix="ctl"
        │
        ├─ TestDeploymentHealth  (no Spark — SDK only)
        │   ├─ test_all_dlt_pipelines_exist
        │   └─ test_no_pipelines_in_error_state
        │
        └─ TestCDCDataIntegrity  (Databricks Connect / Spark)
            ├─ test_bronze_tables_have_rows
            ├─ test_bronze_no_duplicate_primary_keys
            ├─ test_bronze_silver_count_parity
            └─ test_silver_data_freshness
```

---

## Scope

These tests are **read-only** — they query existing table state and DLT pipeline metadata. They do **not** trigger new pipeline runs.

### Deployment Health (`test_deployment_health.py`)

Validates pipeline registration and state via the Databricks SDK (`WorkspaceClient`). No Spark session required.

| Test | What it checks |
|---|---|
| `test_all_dlt_pipelines_exist` | Both Chimera DLT pipelines (`[env]chimeradb-bronze-dlt-pipeline`, `[env]chimeradb-silver-dlt-pipeline`) are registered in the workspace after deploy. |
| `test_no_pipelines_in_error_state` | Neither pipeline is in `FAILED` state or `UNHEALTHY` health. |

> **Scope note:** Only Chimera pipelines are validated. Alchemer and Salesforce pipelines are excluded because they are currently commented out in `databricks.yml` (WIP).

### CDC Data Integrity (`test_cdc_data_integrity.py`)

Validates the state of bronze and silver tables produced by the Chimera CDC pipeline. Uses Databricks Connect to run Spark SQL queries against the live Unity Catalog.

Tables validated (resolved per environment):
- `chimeradb.follow_up_prompts_ctl` (bronze + silver)
- `chimeradb.follow_up_attempts_ctl` (bronze + silver)

Catalog convention: `{catalog_prefix}_{bundle_env}_{layer}`
- Bronze: `ctl_stage_bronze.chimeradb`
- Silver: `ctl_stage_silver.chimeradb`

| Test | What it checks | Threshold |
|---|---|---|
| `test_bronze_tables_have_rows` | Bronze tables are non-empty after deploy. | > 0 rows |
| `test_bronze_no_duplicate_primary_keys` | No duplicate `id` values in bronze — confirms CDC AUTO merge is working correctly. | 0 duplicates |
| `test_bronze_silver_count_parity` | Silver row counts are within 5% of bronze — no unexpected data loss in the Silver transformation. | ≤ 5% variance |
| `test_silver_data_freshness` | Silver tables have a `load_ts` updated within the last 48 hours — confirms the Silver pipeline is running. | ≤ 48 hours |

---

## Environment Resolution

The `DATABRICKS_WORKSPACE` environment variable drives all catalog and pipeline name resolution:

| `DATABRICKS_WORKSPACE` | `catalog_prefix` | `bundle_env` | `affiliate_suffix` |
|---|---|---|---|
| `ctl-stage` | `ctl` | `stage` | `ctl` |
| `ctl-dev` | `ctl` | `dev` | `dedryrun` |
| `ctl-prod` | `ctl` | `prod` | `ctl` |

---

## Running Locally

```bash
DATABRICKS_WORKSPACE=ctl-stage uv run pytest tests/smoke -v -m smoke
```

Requires either:
- A `~/.databrickscfg` profile matching the environment name, **or**
- `DATABRICKS_HOST` + `DATABRICKS_TOKEN` set in the environment.

---

## CI Integration

Smoke tests run automatically after `deploy-stage` in the release workflow (`create-release-from-tag.yml`) when triggered via `workflow_dispatch`. The reusable workflow definition lives in `.github/workflows/smoke-tests.yml`.

Results are uploaded as a JUnit XML artifact (`smoke-results.xml`, retained for 30 days).
