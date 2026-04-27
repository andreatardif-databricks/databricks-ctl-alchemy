# Jira Ticket: Enable Salesforce DLT Pipeline in Dev Environment

## Title

Enable Salesforce DLT Pipeline in Dev Environment

## Type

Story

## Parent / Epic

DATA-2067

## Priority

High

## Labels

salesforce, pipeline, infrastructure, dev

## Description

The Salesforce DLT pipeline code exists in the repository (`src/pipeline_framework/pipelines/salesforce/`) but is **not deployed to any environment**. The pipeline include is commented out in `databricks.yml`, and the Lakeflow Connect connection uses a proof-of-concept name (`ctl-dbx-lfc-poc`). This ticket covers everything needed to make the Salesforce pipeline operational in the dev environment.

### Current State

- Bronze and Silver pipeline YAML definitions exist but are **commented out** in `databricks.yml` includes — `bundle deploy` ignores them entirely.
- A manually-created UC connection named `ctl-dbx-lfc-poc` exists in the dev workspace (created via Databricks UI using OAuth U2M flow).
- The `connection_name` is hardcoded in `pipelines.yml` — not parameterized per environment.
- The Salesforce SP (`run_as_salesforce_sp`) is defined in all environment files but has no deployed pipeline to run.

### What This Ticket Delivers

A fully deployed and running Salesforce DLT pipeline (bronze + silver) in the dev environment, with a production-ready naming convention and parameterized configuration.

---

## Implementation Steps

### Step 1 — Create a Production-Named UC Connection in Dev (Manual, One-Time)

- A Databricks admin performs the OAuth U2M flow via the **Databricks UI** on the dev workspace (`https://dbc-e9387fef-8cf9.cloud.databricks.com`).
- Name the connection: **`ctl-dev-salesforce`** (replacing `ctl-dbx-lfc-poc`).
- Point it at the Salesforce **sandbox** (`is_sandbox: true`).
- Grant `USE CONNECTION` privilege to the `run_as_salesforce_sp` service principal (`219242cc-b594-43f4-890c-1ab57a91ccde`).

> **Note:** Lakeflow Connect only supports OAuth U2M (User-to-Machine) authentication. The initial authorization must be performed by a real user through the Databricks UI. Fully automated M2M connection creation is not possible.

### Step 2 — Parameterize the Connection Name

Currently `connection_name: ctl-dbx-lfc-poc` is hardcoded in `src/pipeline_framework/pipelines/salesforce/pipelines.yml`.

- Add a new variable `salesforce_connection_name` to `databricks.yml` global variables section.
- Set the variable per environment:
  - `environments/dev.yml` → `ctl-dev-salesforce`
  - `environments/dev_local.yml` → `ctl-dev-salesforce` (shares dev workspace)
  - `environments/stage.yml` → `ctl-stage-salesforce` (placeholder, not created yet)
  - `environments/prod.yml` → `ctl-prod-salesforce` (placeholder, not created yet)
- Update `pipelines.yml` to use `${var.salesforce_connection_name}` instead of the hardcoded value.

### Step 3 — Uncomment the Salesforce Include in `databricks.yml`

Change the include section from:
```yaml
# - src/pipeline_framework/pipelines/salesforce/*.yml
```
to:
```yaml
- src/pipeline_framework/pipelines/salesforce/*.yml
```

This is what makes `bundle deploy` pick up the Salesforce pipelines.

### Step 4 — Validate & Deploy to Dev

- Run `databricks bundle validate -t dev` to confirm the bundle resolves correctly.
- Deploy with `databricks bundle deploy -t dev`.
- Verify both pipelines appear in the dev workspace:
  - `salesforce-bronze-dlt-pipeline` (Lakeflow Connect ingestion)
  - `salesforce-silver-dlt-pipeline` (Alchemy framework transformation)
- Trigger a run of the bronze pipeline and confirm data lands in `ctl_dev_bronze.salesforcedb`.
- Trigger a run of the silver pipeline and confirm data lands in `ctl_dev_silver.salesforcedb`.

### Step 5 — Update Documentation

- Update `docs/salesforce-connection-setup.md`:
  - Replace references to `ctl-dbx-lfc-poc` with the new naming convention (`ctl-<env>-salesforce`).
  - Document the per-environment connection naming pattern.
  - Add a runbook for the one-time OAuth U2M consent flow.
  - Remove/update the broken CI snippet that incorrectly sets `refresh_token` to the same value as `consumer_key`.

---

## Acceptance Criteria

- [ ] A production-named UC connection (`ctl-dev-salesforce`) exists in the dev Databricks workspace with OAuth U2M auth to the Salesforce sandbox.
- [ ] `connection_name` is parameterized as `${var.salesforce_connection_name}` in `pipelines.yml` with per-environment values in all environment YAML files.
- [ ] Salesforce pipeline include is uncommented in `databricks.yml`.
- [ ] Both bronze and silver DLT pipelines deploy successfully to dev via `databricks bundle deploy -t dev`.
- [ ] Bronze pipeline runs and ingests data into `ctl_dev_bronze.salesforcedb.*` tables.
- [ ] Silver pipeline runs and promotes data into `ctl_dev_silver.salesforcedb.*` tables with redaction applied.
- [ ] `docs/salesforce-connection-setup.md` is updated with the naming convention and OAuth runbook.

---

## Out of Scope

| Item | Reason |
|---|---|
| Stage/Prod connection creation | Different Salesforce orgs, different SPs — separate tickets per environment |
| CI automation of connection creation | Blocked by U2M limitation — only semi-automatable after manual token generation |
| Token rotation strategy | Depends on understanding token expiry behavior in prod first |
| Adding new Salesforce objects beyond the current 10 | Separate feature work |
| Silver PII scrubbing for tables with empty `silver: {}` config | Separate data quality ticket |

---

## Technical References

- Pipeline definitions: `src/pipeline_framework/pipelines/salesforce/pipelines.yml`
- Table config: `src/pipeline_framework/pipelines/salesforce/tables.conf`
- Bundle config: `databricks.yml` (includes section, lines ~140-145)
- Environment configs: `environments/dev.yml`, `environments/dev_local.yml`, `environments/stage.yml`, `environments/prod.yml`
- Existing docs: `docs/salesforce-connection-setup.md`
- Dev workspace: `https://dbc-e9387fef-8cf9.cloud.databricks.com`
- Dev Salesforce SP: `219242cc-b594-43f4-890c-1ab57a91ccde`
