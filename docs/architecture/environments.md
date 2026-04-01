# Environments & Configuration

> **DAB root config:** `databricks.yml`
> **Environment configs:** `environments/*.yml`

---

## Overview

Alchemy deploys to multiple Databricks workspaces via Databricks Asset Bundles (DAB). Each
environment has its own workspace, catalogs, service principals, and secrets. Environment
configuration flows through DAB variables that are substituted into pipeline definitions
and table configurations at deploy time.

---

## Environment Map

| Environment | Workspace | Region | DAB Target | Affiliate Suffix | Purpose |
|-------------|-----------|--------|------------|-----------------|---------|
| `ctl-dev` | `dbc-e9387fef-8cf9` | us-east-1 | `dev` | `dedryrun` | Development — auto-deploys from `dev` branch |
| `ctl-external-contractors` | separate workspace | us-east-1 | `external_contractors_v4c` | `ctl` | External contractor access |
| `ctl-stage` | `dbc-36c5863a-d602` | us-east-1 | `stage` | `ctl` | Staging — validation before prod |
| `ctl-prod` | `dbc-4c23fcf2-fac4` | us-east-1 | `prod` | `ctl` | US production |
| `tai-prod` | separate workspace | eu-west-1 | `prod` | `ctl` | Ireland production (TAI) |

### Local Development Targets

| Target | Based On | User Prefix | Purpose |
|--------|----------|-------------|---------|
| `dev_local` | `ctl-dev` | `${workspace.current_user.short_name}_` | Isolated local dev (user-prefixed tables) |
| `external_contractors_v4c_local` | `ctl-external-contractors` | `${workspace.current_user.short_name}_` | Isolated local dev for ext. contractors |

---

## DAB Variables

Defined in `databricks.yml` and overridden per environment in `environments/*.yml`.

### Global Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `bundle_env` | — | Environment identifier (dev, stage, prod, external_contractors_v4c) |
| `bundle_source_path` | — | Workspace path for synced bundle files |
| `serverless` | `false` | Enable DLT serverless compute |
| `user_prefix` | `""` | Table name prefix for local dev isolation |
| `affiliate_suffix` | — | Suffix for CDC table names (dedryrun, ctl) |
| `admin_group` | — | Admin group for workspace permissions |
| `admin_user` | — | Admin user identity |
| `run_as_chimera_sp` | — | Service principal UUID for Chimera pipelines |
| `run_as_salesforce_sp` | — | Service principal UUID for Salesforce pipelines |
| `run_as_alchemer_sp` | — | Service principal UUID for Alchemer pipelines |
| `service_credential_name` | — | UC credential name for AWS Secrets Manager access |
| `datadog_secret_arn` | — | ARN for Datadog API key in AWS Secrets Manager |
| `alchemy_version` | `0.0.1` | Wheel version for UC Volume path |

### How Variables Flow

```
databricks.yml (defaults)
    ↓
environments/{target}.yml (overrides)
    ↓
DAB deploy resolves ${var.xxx}
    ↓
pipelines.yml (DLT pipeline definitions)
    │
    ├── Spark config: env, affiliate_suffix, user_prefix, bundle_env
    │       ↓
    │   pipeline_entry.py reads Spark config
    │       ↓
    │   tables.conf substitution: ${env}, ${affiliate_suffix}
    │
    ├── Pipeline name: [${var.bundle_env}] chimeradb-bronze-dlt-pipeline
    ├── Catalog: ctl_${var.bundle_env}_bronze
    ├── Run-as: ${var.run_as_chimera_sp}
    └── Libraries: /Volumes/ctl_${var.bundle_env}_silver/commons/external_libraries/...
```

---

## Catalog Naming Convention

```
{catalog_prefix}_{bundle_env}_{layer}
```

| Environment | Bronze Catalog | Silver Catalog |
|-------------|---------------|----------------|
| dev | `ctl_dev_bronze` | `ctl_dev_silver` |
| stage | `ctl_stage_bronze` | `ctl_stage_silver` |
| prod | `ctl_prod_bronze` | `ctl_prod_silver` |
| external_contractors | `ctl_external_contractors_v4c_bronze` | `ctl_external_contractors_v4c_silver` |

Schema is always `chimeradb` (per data source).

---

## Pipeline Naming Convention

```
[{bundle_env}] {source}-{layer}-dlt-pipeline
```

Examples:
- `[dev] chimeradb-bronze-dlt-pipeline`
- `[stage] chimeradb-silver-dlt-pipeline`
- `[prod] chimeradb-bronze-dlt-pipeline`

The `wait-for-pipeline-health.yml` workflow uses this naming convention to discover pipelines:
it splits the environment name (e.g., `ctl-stage` → `stage`) and filters for pipelines
whose name starts with `[stage]`.

---

## Credential Flow

### CI/CD (GitHub Actions)

```
GitHub OIDC Token
    ↓
AWS IAM Role (vars.GH_AWS_ROLE_ARN per GitHub Environment)
    ↓
AWS Secrets Manager
    ↓
Databricks host + token
```

No Databricks credentials are stored in GitHub Secrets. The only non-OIDC secret is
`DATADOG_CI_ALCHEMY` (Datadog API key for DORA events).

### Secret Naming Convention

```
{environment}-{region}/{environment}-{region}-github-actions/credentials
```

| Environment | Secret ID |
|-------------|-----------|
| ctl-dev | `ctl-dev-us-east-1/ctl-dev-us-east-1-github-actions/credentials` |
| ctl-stage | `ctl-stage-us-east-1/ctl-stage-us-east-1-github-actions/credentials` |
| ctl-prod | `ctl-prod-us-east-1/ctl-prod-us-east-1-github-actions/credentials` |
| tai-prod | `tai-prod-eu-west-1/tai-prod-eu-west-1-github-actions/credentials` |

Each secret contains JSON: `{"host": "https://...", "token": "dapi..."}`.

### Pipeline Runtime (Databricks)

Pipelines access secrets via a UC service credential:

| Environment | Service Credential |
|-------------|-------------------|
| ctl-stage | `ctl-stage-us-east-1-aws-secrets-manager` |
| ctl-prod | `ctl-prod-us-east-1-aws-secrets-manager` |

Used by `src/utils/secret_manager.py` and `src/utils/datadog_event_hook.py` to retrieve
Datadog API keys and other secrets at pipeline runtime.

### Local Development

Developers authenticate via Databricks CLI profiles (`DATABRICKS_CONFIG_PROFILE` environment
variable or `.databrickscfg` file). No AWS role assumption required.

---

## GitHub Environments

| GitHub Environment | Protection Rules | Used By |
|--------------------|-----------------|---------|
| `ctl-databricks/ctl-dev-tests` | None (auto-approve) | `unit-tests.yml` (default) |
| `ctl-databricks/ctl-dev` | None (auto-approve) | `ctl-dev-deploy.yml` |
| `ctl-databricks/ctl-stage` | Requires approval | `promote-release.yml`, `ctl-stage-deploy.yml` |
| `ctl-databricks/ctl-prod` | Requires approval, deployment branch: main | `promote-release.yml`, `deploy-from-tag.yml`, `ctl-prod-deploy.yml` |
| `tai-databricks/tai-prod-tests` | Requires approval | `tai-prod-deploy.yml` (wheels + tests) |
| `tai-databricks/tai-prod` | Requires approval, deployment branch: main | `tai-prod-deploy.yml` (deploy) |

---

## UC Volume Paths

Wheels are published to Unity Catalog Volumes for DLT pipeline library dependencies.

```
dbfs:/Volumes/ctl_{project_packages_group}_silver/commons/external_libraries/
```

| Environment | Volume Path |
|-------------|-------------|
| dev | `/Volumes/ctl_dev_silver/commons/external_libraries/` |
| stage | `/Volumes/ctl_stage_silver/commons/external_libraries/` |
| prod | `/Volumes/ctl_prod_silver/commons/external_libraries/` |

Contents:
- `pycryptodome-3.23.0-*.whl`
- `phonenumbers-9.0.21-*.whl`
- `alchemy-0.0.1-py3-none-any.whl`

---

## Environment-Specific Configuration Details

### `environments/dev.yml`

- Workspace host: `https://dbc-e9387fef-8cf9.cloud.databricks.com`
- `serverless: false`
- `affiliate_suffix: "dedryrun"` — dev uses dry-run table names to avoid polluting production table namespaces
- Admin group: `databricks-ctl-dev-us-east-1-data-eng`
- Service principals configured for Chimera, Salesforce, Alchemer

### `environments/stage.yml`

- Workspace host: `https://dbc-36c5863a-d602.cloud.databricks.com`
- `serverless: false`
- `affiliate_suffix: "ctl"` — same table names as production
- Service credential: `ctl-stage-us-east-1-aws-secrets-manager`
- Datadog secret ARN configured for pipeline monitoring

### `environments/prod.yml`

- Workspace host: `https://dbc-4c23fcf2-fac4.cloud.databricks.com`
- `serverless: false`
- `affiliate_suffix: "ctl"`
- Git source: `main` branch only
- Service principals configured for all data sources

### `environments/dev_local.yml`

- Same workspace as `ctl-dev`
- `mode: development` — enables isolated deployment
- `user_prefix: ${workspace.current_user.short_name}_` — prefixes all table names with developer's name
- `bundle_source_path` includes user-specific path for workspace file isolation
