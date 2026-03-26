# Testing Architecture

> **Test root:** `tests/`
> **Config:** `pyproject.toml` `[tool.pytest.ini_options]`
> **Naming convention:** `*_test.py` (enforced by pre-commit hook)

---

## Overview

Alchemy has four test tiers, each with a different scope, execution environment, and purpose:

| Tier | Location | Runs On | Triggered By | Purpose |
|------|----------|---------|-------------|---------|
| Unit | `tests/unit/` | GitHub Actions runner (DatabricksConnect) | PR, merge, release | Validate framework logic in isolation |
| Integration | `tests/integration/` | GitHub Actions runner | Push/schedule to dev/stage | Validate cross-module wiring |
| Smoke | `tests/smoke/` | GitHub Actions runner (DatabricksConnect) | Post-deploy (via `smoke-tests.yml`) | Validate live environment health |
| UAT | `tests/uat/` | Databricks notebook | Manual | End-to-end validation in Databricks UI |

---

## Test Configuration

### `pyproject.toml`

```toml
[tool.pytest.ini_options]
pythonpath = "src"
testpaths = ["tests"]
env_files = [".env"]
markers = [
    "slow: marks tests as slow",
    "smoke: marks tests as post-deploy smoke tests",
]
```

### Pre-commit Hook

Test files must follow the `*_test.py` naming convention (not `test_*.py`). This is enforced
by a pre-commit hook (`python tests naming`).

---

## Root Fixtures (`tests/conftest.py`)

### `spark` (session scope)

Creates a DatabricksConnect `SparkSession` for all tests that need Databricks compute.

**Authentication:**
- CI/CD: `DATABRICKS_HOST` + `DATABRICKS_TOKEN` (set by workflow from AWS Secrets Manager)
- Local: `DATABRICKS_CONFIG_PROFILE` (Databricks CLI profile)

**Compute:** Serverless via `DATABRICKS_SERVERLESS_COMPUTE_ID=auto`

**Library installation:** Automatically installs the Alchemy wheel and `phonenumbers` package
on the remote cluster. The wheel path is resolved dynamically:

```
/Volumes/{catalog_prefix}_{bundle_env}_silver/commons/external_libraries/alchemy-{version}-py3-none-any.whl
```

Where `catalog_prefix` and `bundle_env` are parsed from `DATABRICKS_WORKSPACE` or
`DATABRICKS_CONFIG_PROFILE`.

### Environment Parsing

The helper `_get_catalog_and_env()` parses workspace names into catalog prefix and bundle env:

| Input | Catalog Prefix | Bundle Env |
|-------|---------------|------------|
| `ctl-dev` | `ctl` | `dev` |
| `ctl-stage` | `ctl` | `stage` |
| `ctl-prod` | `ctl` | `prod` |
| `ctl-external-contractors` | `ctl` | `external_contractors_v4c` |

---

## Unit Tests (`tests/unit/`)

45+ test files covering every module in the framework. Tests use DatabricksConnect for
Spark operations but validate logic in isolation with mocked or minimal data.

### Key Test Files

**Configuration:**
- `config_loader_test.py` — YAML loading, environment variable substitution
- `pipeline_config_unified_test.py` — `PipelineConfig.from_unified_yaml()` end-to-end
- `config_merger_test.py` — Config merging and precedence resolution
- `source_path_builder_test.py` — S3/Delta path construction per layer
- `table_name_resolver_test.py` — User prefix application and extraction
- `spec_factory_test.py` — Reader-specific spec creation

**Readers:**
- `json_cloudfiles_reader_test.py` — Auto Loader JSON reader behavior
- `streaming_table_reader_test.py` — Delta streaming table reader

**Transformers:**
- `type_cast_transformer_test.py` — Type casting
- `field_redaction_transformer_test.py` — Field redaction with conditions
- `batch_privateai_scrubber_transformer_test.py` — PrivateAI PII scrubbing
- `load_timestamp_transformer_test.py` — Timestamp column addition
- `vrd_transformer_test.py` — VRD filtering
- `trim_phone_transformer_test.py` — Phone number normalization
- `lowercase_columns_transformer_test.py` — Column name lowercasing

**Loaders:**
- `merge_loader_test.py` — MERGE operations
- `append_loader_test.py` — APPEND operations
- `streaming_table_builder_cdc_test.py` — CDC flow building and registration

**Pipeline:**
- `pipeline_entry_test.py` — Entry point execution and table iteration
- `pipeline_coordinator_test.py` — Read → transform → load orchestration

**Utilities:**
- `datadog_event_hook_test.py` — Datadog event sending
- `secret_manager_test.py` — Secret retrieval
- `decrypt_strategy_test.py` — Decryption
- `reprocessing_manager_test.py` — Quarantine reprocessing

### Execution

```bash
# CI/CD (unit-tests.yml)
uv run pytest tests/unit -v --tb=short -n auto --junitxml=test-results.xml --cov=src --cov-report=xml

# Local
uv run pytest tests/unit -v -n auto
```

`-n auto` uses `pytest-xdist` for parallel test execution across CPU cores.

---

## Integration Tests (`tests/integration/`)

9 test files that validate cross-module behavior — configuration resolution, factory wiring,
and end-to-end transformer chains.

### Key Test Files

- `config_isolation_test.py` — Verifies config precedence doesn't leak between tables
- `factory_wiring_test.py` — Validates factory pattern produces correct types
- `loader_fallback_test.py` — Loader selection fallback logic
- `privacy_redaction_test.py` — Privacy scrubbing + redaction together
- `source_path_test.py` — Source path resolution across layers and environments
- `transformer_chain_test.py` — Multiple transformers chained correctly
- `user_prefix_dev_isolation_test.py` — User prefix isolation works end-to-end

### Execution

```bash
# CI/CD (integration-tests.yml)
uv run pytest tests/integration -v --tb=short --junitxml=integration-results.xml
```

---

## Smoke Tests (`tests/smoke/`)

Post-deploy tests that validate a live Databricks environment is healthy. Run automatically
after every deployment via `smoke-tests.yml`.

### Smoke Test Fixtures (`tests/smoke/conftest.py`)

Session-scoped fixtures that parse the target environment:

| Fixture | Returns | Example |
|---------|---------|---------|
| `catalog_prefix` | Catalog prefix string | `ctl` |
| `bundle_env` | Bundle environment string | `stage`, `prod` |
| `affiliate_suffix` | Table name suffix | `ctl` (stage/prod), `dedryrun` (dev) |
| `workspace_client` | Databricks SDK `WorkspaceClient` | Authenticated client for API calls |
| `deploy_timestamp` | ISO8601 string or None | `2026-03-25T14:30:00Z` (set by CI only) |

The `affiliate_suffix` mapping:

| Bundle Env | Suffix |
|-----------|--------|
| `stage` | `ctl` |
| `prod` | `ctl` |
| `dev` | `dedryrun` |
| `external_contractors_v4c` | `ctl` |

### Test Files

#### `test_deployment_health.py`

Validates pipeline infrastructure is healthy:
- DLT pipelines exist and are in expected state
- Pipeline configuration matches expected values

#### `test_cdc_data_integrity.py`

Validates data correctness in Bronze and Silver:
- Tables exist and have data
- No unexpected duplicates in Bronze
- Bronze-to-Silver row count parity within tolerance
- Silver data freshness (latest `load_ts` is recent)

Uses `# noqa: S608` on `spark.sql()` f-string calls (internal-only queries against known
catalog/schema/table names — not user input).

#### `post_deploy_quality_test.py`

Post-deploy data quality checks that only run when `DEPLOY_TIMESTAMP` is set (CI/CD only,
skip gracefully in local/manual runs):

| Test | What It Checks |
|------|---------------|
| `test_bronze_receiving_new_data` | Bronze has rows with `load_ts > deploy_timestamp` |
| `test_silver_receiving_new_data` | Silver has rows with `load_ts > deploy_timestamp` |
| `test_post_deploy_error_rate_stable` | Silver error rate ≤ 5% for post-deploy rows |
| `test_cross_layer_parity_post_deploy` | Bronze-Silver row count variance ≤ 10% for post-deploy data |

These tests validate that the newly deployed code is actively processing data correctly,
not just that historical data exists.

### Execution

```bash
# CI/CD (smoke-tests.yml)
DEPLOY_TIMESTAMP=2026-03-25T14:30:00Z \
DATABRICKS_WORKSPACE=ctl-stage \
uv run pytest tests/smoke -v --tb=short -m smoke --junitxml=smoke-results.xml

# Local (post-deploy checks will skip)
DATABRICKS_CONFIG_PROFILE=ctl-stage uv run pytest tests/smoke -v -m smoke
```

---

## UAT Tests (`tests/uat/`)

Notebook-based tests for end-to-end validation in the Databricks UI.

```
tests/uat/notebooks/tests/
├── base_test.py       # Base test class
├── setup_test.py      # Test environment setup
├── bronze_test.py     # Bronze layer assertions
└── silver_test.py     # Silver layer assertions
```

These are run manually by developers in the Databricks workspace, not by CI/CD.

---

## Linting

Two lint checks run as part of `unit-tests.yml`:

| Check | Command | Blocks PR |
|-------|---------|-----------|
| Ruff lint | `uv run ruff check src tests --output-format=github` | Yes |
| Ruff format | `uv run ruff format src tests --check` | Yes |

### Ruff Configuration (`pyproject.toml`)

- Target: Python 3.12
- Line length: 88
- Rules: E, W, F, I, UP, B, S, PD, T20, C4, TID, A
- Test file exceptions: S101 (assert allowed), S106 (hardcoded password patterns), E402, T201 (print allowed)

There is also a legacy `lint.yml` workflow that runs non-blocking Ruff and uploads an artifact.
It adds no gating value and is a candidate for removal.

---

## Coverage

Unit tests generate coverage reports:
- Terminal: `--cov-report=term-missing`
- XML: `--cov-report=xml:coverage.xml`
- Source: `--cov=src`

Coverage artifacts are uploaded to GitHub Actions and retained for 30 days.

---

## Test Dependencies

From `pyproject.toml` dev dependencies:

| Package | Purpose |
|---------|---------|
| `pytest` | Test framework |
| `pytest-cov` | Coverage reporting |
| `pytest-xdist>=3.5.0` | Parallel test execution (`-n auto`) |
| `pytest-dotenv>=0.5.2` | Load `.env` file in tests |
| `databricks-connect==17.*` | DatabricksConnect for remote Spark |
| `databricks-sdk>=0.68.0` | Databricks SDK for API calls |
| `databricks-dlt` | DLT library stubs for type checking |
| `chispa>=0.11.1` | DataFrame assertion library |
| `jsonschema` | JSON schema validation in tests |
