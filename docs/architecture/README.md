# Alchemy Architecture

> **Last updated:** 2026-03-25

Alchemy is a configuration-driven DLT (Delta Live Tables) pipeline framework for ingesting,
transforming, and loading data through a Bronze-Silver medallion architecture on Databricks.
It is deployed across multiple environments (dev, stage, prod) via GitHub Actions and
Databricks Asset Bundles (DAB).

---

## Table of Contents

| Document | Description |
|----------|-------------|
| [Pipeline Framework](pipeline-framework.md) | Core framework architecture: entry point, config system, readers, transformers, loaders, and data flow |
| [CI/CD](ci-cd.md) | GitHub Actions workflows, deployment automation, promotion strategy, and rollback |
| [Environments](environments.md) | Databricks workspaces, DAB targets, environment variables, and credential flow |
| [Testing](testing.md) | Test strategy, unit/integration/smoke test structure, fixtures, and coverage |

---

## Repository Structure

```
alchemy/
├── databricks.yml                          # DAB root config — bundle name, variables, includes
├── pyproject.toml                          # Python project metadata, dependencies, ruff config
├── .python-version                         # Python 3.12
├── .pre-commit-config.yaml                 # Pre-commit hooks (ruff, pytest naming)
│
├── src/
│   ├── pipeline_framework/                 # Core DLT framework
│   │   ├── pipeline_entry.py               # Main entry point — called by DLT pipelines
│   │   ├── pipeline_coordinator.py         # Orchestrates read → transform → load
│   │   ├── config/                         # Configuration loading, merging, resolution
│   │   ├── reader/                         # Data source readers (S3 JSON, Delta streaming)
│   │   ├── transformer/                    # Data transformations (8 transformer types)
│   │   ├── loader/                         # Data loaders (merge, append, CDC)
│   │   └── pipelines/                      # Pipeline definitions per data source
│   │       ├── chimera/                    # Chimera CDC — bronze + silver DLT pipelines
│   │       │   ├── pipelines.yml           # DLT pipeline resource definitions
│   │       │   └── tables.conf             # Unified multi-table YAML config
│   │       ├── salesforce/                 # Salesforce ingestion (WIP)
│   │       └── alchemer/                   # Alchemer ingestion (WIP)
│   └── utils/                              # Shared utilities
│       ├── datadog_event_hook.py           # Datadog pipeline event integration
│       ├── secret_manager.py               # AWS/Databricks secret retrieval
│       ├── decrypt_strategy.py             # Column decryption
│       ├── reprocessing_manager.py         # Table reprocessing/quarantine
│       └── scrubber/                       # PrivateAI PII scrubbing
│
├── environments/                           # DAB environment-specific configurations
│   ├── dev.yml                             # ctl-dev workspace
│   ├── stage.yml                           # ctl-stage workspace
│   ├── prod.yml                            # ctl-prod workspace
│   ├── dev_local.yml                       # Local dev with user-prefixed tables
│   ├── external_contractors_v4c.yml        # External contractors workspace
│   └── external_contractors_v4c_local.yml  # External contractors local dev
│
├── tests/
│   ├── conftest.py                         # Root fixtures (DatabricksConnect spark session)
│   ├── unit/                               # 45+ unit test files
│   ├── integration/                        # 9 integration test files
│   ├── smoke/                              # Post-deploy smoke tests (4 files)
│   └── uat/                                # UAT notebooks
│
├── .github/
│   ├── PROD_PROMOTION_CHECKLIST.md         # Approval checklist for prod reviewers
│   ├── scripts/
│   │   └── report_failure_events.js        # Datadog DORA failure reporter
│   └── workflows/                          # GitHub Actions CI/CD
│       ├── promote-release.yml             # Primary release path: stage → validate → prod
│       ├── deploy-from-tag.yml             # Rollback: deploy previous tag to prod
│       ├── create-release-from-tag.yml     # Legacy release workflow (superseded)
│       ├── wait-for-pipeline-health.yml    # Post-deploy DLT pipeline health polling
│       ├── deploy-databricks.yml           # Reusable: validate + bundle deploy
│       ├── smoke-tests.yml                 # Reusable: post-deploy smoke tests
│       ├── unit-tests.yml                  # Reusable: pytest + ruff
│       ├── publish-public-wheels.yml       # Reusable: PyPI wheels → UC Volume
│       ├── publish-private-wheels.yml      # Reusable: Alchemy wheel → UC Volume
│       ├── ctl-dev-deploy.yml              # Auto-deploy to ctl-dev on push to dev
│       ├── ctl-external-contractors-deploy.yml  # Auto-deploy to external contractors
│       ├── ctl-stage-deploy.yml            # Manual standalone stage deploy
│       ├── ctl-prod-deploy.yml             # Manual break-glass prod deploy
│       └── tai-prod-deploy.yml             # Manual TAI Ireland prod deploy
│
└── docs/
    ├── architecture/                       # This directory
    ├── proposals/                          # Design proposals
    ├── PIPELINE_FRAMEWORK_GUIDE.md         # Detailed framework usage guide
    └── ...                                 # Setup guides, learnings, analysis docs
```

---

## Key Concepts

### Medallion Architecture

Alchemy implements a two-layer medallion architecture for each data source:

- **Bronze**: Raw ingestion from S3 via Auto Loader. Data is appended/merged as-is with minimal transformation (load timestamp only). Schema is auto-inferred with rescued data column for malformed records.
- **Silver**: CDC-driven transformation from Bronze. Reads Bronze's Change Data Feed, applies transformations (PII scrubbing, redaction, type casting), and writes as SCD Type 1 (latest state only).

### Configuration-Driven

All pipeline behavior is defined in YAML (`tables.conf`), not code. Adding a new table requires adding a YAML block — no Python changes. The framework resolves configuration through a precedence chain: `table-level > layer-specific > layer_defaults`.

### Factory Pattern

Readers, transformers, and loaders are instantiated via factories based on configuration strings. This decouples the orchestration logic from specific implementations.

### User Prefix Isolation

For local development, each developer gets isolated tables via a `user_prefix` that prepends their name to every table. Example: `amaramaldo_follow_up_prompts_ctl` coexists alongside `follow_up_prompts_ctl` in the same schema. This mechanism is built into `TableNameResolver` and flows through DAB variables.
