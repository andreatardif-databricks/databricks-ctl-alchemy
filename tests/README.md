# Alchemy Pipeline Framework – Test Suite

## Overview

This directory contains the full test suite for the Alchemy streaming pipeline framework.
The framework drives medallion-architecture (Bronze → Silver) pipelines across 30+ sources
using a configuration-driven model built on Databricks DLT.

Tests are split into three suites with different infrastructure requirements:

| Suite | Directory | Requires | Run with |
|---|---|---|---|
| Unit | `tests/unit/` | No live Databricks connection | `uv run pytest tests/unit/` |
| Integration | `tests/integration/` | Databricks Connect | `uv run pytest tests/integration/` |
| Smoke | `tests/smoke/` | Live deployed pipeline | `uv run pytest tests/smoke/` |

---

## Quick Start

```bash
# Install dependencies
uv sync

# Run only unit tests (no Databricks needed)
uv run pytest tests/unit/ -v

# Run unit + integration (needs DATABRICKS_CONFIG_PROFILE or DATABRICKS_HOST+TOKEN)
uv run pytest tests/unit/ tests/integration/ -v

# Run everything
uv run pytest -v
```

---

## Test File Map

### Unit Tests (`tests/unit/`)

#### New factory / builder / coordinator tests (added in QA story)

| File | What it tests | Key contracts |
|---|---|---|
| `spec_factory_test.py` | `create_spec()` routing | `json` → JSONSpec; `streaming_table` → None; unknown → None; errors wrapped as ValueError |
| `reader_factory_test.py` | `create_reader()` routing | `json` → JSONCloudFilesReader; `streaming_table` → StreamingTableReader; case-insensitive; unknown → ValueError |
| `streaming_table_reader_test.py` | `StreamingTableReader` init and read paths | `read_change_feed=False` → `readStream.table()`; `True` → `format("delta").option("readChangeFeed","true")`; three columns always added |
| `transformer_factory_test.py` | `create_transformer_pipeline()` | empty → None; single → direct instance; multiple → TransformerPipeline; all 9 names parametrised; unknown → ValueError |
| `loader_factory_test.py` | `create_pipeline_loader()` routing | merge/dlt_merge/streaming/cdc → MergeLoader; append/dlt_append → AppendLoader; **case-sensitive** (unlike ReaderFactory); unknown → ValueError |
| `streaming_table_builder_test.py` | `StreamingTableBuilder` class methods | Bronze: single table + `expect_all`; Silver: quarantine + main + `expect_all_or_drop`; CDC sequence_by fallback to `load_ts`; `register_view(None)` → ValueError |
| `pipeline_coordinator_test.py` | `StreamingPipelineCoordinator.run()` | factory call order; `build_and_register(reader, transformer)` called; None transformer passed through; loader returned |

#### Existing tests (extended)

| File | Added tests |
|---|---|
| `config_merger_test.py` | `primary_keys` / `sequence_by` / `transformers_extend` skip-key contracts; direct `transformers` key replaces defaults; `merge_transformers` edge cases |
| `source_path_builder_test.py` | Bronze uses `original_table_name` (not user-prefixed); Silver uses prefixed name; explicit `source_path` overrides both |
| `eval_safety_comparison_test.py` | `FieldRedactionTransformer` absorbs eval errors → `error_details`; `VRDTransformer` propagates eval errors (documented gap) |

#### Pre-existing unit tests

| File | What it tests |
|---|---|
| `config_loader_test.py` | YAML loading and variable substitution |
| `config_merger_test.py` | ConfigMerger merge rules |
| `source_path_builder_test.py` | Bronze / Silver source path construction |
| `table_name_resolver_test.py` | User-prefix application |
| `vrd_transformer_test.py` | VRDTransformer filter logic (needs Spark) |
| `field_redaction_transformer_test.py` | FieldRedactionTransformer (needs Spark) |
| `type_cast_transformer_test.py` | TypeCastTransformer (needs Spark) |
| `trim_phone_transformer_test.py` | TrimPhoneTransformer (needs Spark) |
| `load_timestamp_transformer_test.py` | LoadTimestampTransformer (needs Spark) |
| `lowercase_columns_transformer_test.py` | LowercaseColumnsTransformer (needs Spark) |
| `append_loader_test.py` | AppendLoader.build_and_register() |
| `merge_loader_test.py` | MergeLoader.build_and_register() |
| `streaming_table_builder_cdc_test.py` | CDC flow registration edge cases |
| `eval_safety_comparison_test.py` | eval() sandbox security |
| `all_configs_test.py` | All YAML configs parse without error |
| `pipeline_config_unified_test.py` | PipelineConfig.from_unified_yaml() |
| `pipeline_entry_test.py` | pipeline_entry.py wiring |
| `monitoring_test.py` | Monitoring metric emission |
| `performance_baseline_test.py` | P2 boundary / performance (separate story) |

### Integration Tests (`tests/integration/`)

| File | What it tests |
|---|---|
| `factory_wiring_test.py` | Bronze + Silver loader created from same config |
| `config_isolation_test.py` | Config mutations don't leak between pipeline runs |
| `source_path_test.py` | Source path resolution end-to-end |
| `transformer_chain_test.py` | Multi-transformer pipeline applied to real DataFrame |
| `privacy_redaction_test.py` | Redaction + PrivateAI transformer chain |
| `user_prefix_dev_isolation_test.py` | User-prefix isolation in dev environments |
| `typecast_invalid_test.py` | TypeCast on invalid data produces error_details |
| `loader_fallback_test.py` | Loader fallback behaviour |
| `encryption_chain_test.py` | Encryption → decryption round-trip |

### Smoke Tests (`tests/smoke/`)

Run against a **deployed** DLT pipeline to verify post-deploy health.

| File | What it tests |
|---|---|
| `deployment_health_test.py` | Pipeline registered and tables exist |
| `cdc_data_integrity_test.py` | CDC flow produces correct row counts |
| `post_deploy_quality_test.py` | Data quality expectations pass |

---

## Shared Fixtures (`tests/unit/conftest.py`)

| Fixture | Scope | Description |
|---|---|---|
| `mock_dp` | function | `pyspark.pipelines` MagicMock; reset before/after each test |
| `temp_yaml_file` | function | Writes a YAML string to a tmp file; returns path |
| `mock_aws_secrets` | function | Stubs `boto3.client` so Secrets Manager never makes real calls |
| `base_config` | function | Minimal `PipelineConfig(table="test_table", reader="json", loader="append")` |

The root `tests/conftest.py` provides:

| Fixture | Scope | Description |
|---|---|---|
| `spark` | session | Remote Databricks Connect `SparkSession` (needs auth env vars) |

---

## Test Priority Reference

Tests are tagged **P0** (must-pass before any release) and **P1** (edge cases).

| Priority | Count | Focus |
|---|---|---|
| P0 | ~103 | Regressions, security contracts, core routing correctness |
| P1 | ~85 | Edge cases, integration wiring, boundary conditions |
| P2 | TBD | Performance / boundary (separate ticket) |

---

## Documented Behavioral Gaps (filed as follow-up tickets)

These gaps are **tested and locked in** as current behaviour. Tests will fail
when the gaps are fixed, signalling that the fix was intentional.

1. **`VRDTransformer` eval errors propagate** – unlike `FieldRedactionTransformer`
   which catches and records to `error_details`, `VRDTransformer` lets exceptions
   escape to the Spark worker. See `eval_safety_comparison_test.py`.

2. **`LoaderFactory` is case-sensitive** – `create_pipeline_loader` does no `.lower()`
   normalisation, unlike `create_reader`. `"Merge"` raises `ValueError`.
   See `loader_factory_test.py`.

3. **`validate_single_config` return-type inconsistency** – returns a 3-tuple on
   fatal errors; callers expecting a 2-tuple will fail on unpack.

4. **AWS Secrets Manager timing** – `DecryptionTransformer` may fetch secrets
   per-row rather than per-init, causing performance regressions at scale.

---

## How to Add New Tests

1. **New source type?** Add routing tests to `spec_factory_test.py` and
   `reader_factory_test.py`.

2. **New transformer?** Add the `(name, ExpectedClass)` tuple to
   `_KNOWN_TRANSFORMERS` in `transformer_factory_test.py`.

3. **New loader type?** Add parametrised entries to the merge/append fixture
   lists in `loader_factory_test.py`.

4. **New YAML config?** `all_configs_test.py` auto-discovers and parses all
   configs in `configs/` — no manual additions needed.

5. **Security-sensitive path?** Place in `eval_safety_comparison_test.py` and
   tag with `# P0-security` in the docstring.
