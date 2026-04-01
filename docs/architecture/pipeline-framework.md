# Pipeline Framework Architecture

> **Source:** `src/pipeline_framework/`
> **Entry point:** `pipeline_entry.py`
> **Config format:** Unified multi-table YAML (`tables.conf`)

---

## Overview

The pipeline framework is a configuration-driven system that creates DLT (Delta Live Tables)
streaming pipelines from YAML definitions. Each data source (Chimera, Salesforce, Alchemer)
has its own pipeline definitions and table configuration. The framework handles reading from
source, applying transformations, and loading into Delta tables — all orchestrated through
a factory pattern that maps config strings to implementations.

---

## Execution Flow

```
DLT Pipeline (Databricks)
    │
    │  Calls pipeline_entry.py with parameters from pipelines.yml:
    │    config_path, layer, env, affiliate_suffix, user_prefix
    │
    ▼
pipeline_entry.py
    │
    │  For each table defined in tables.conf:
    │
    ├── PipelineConfig.from_unified_yaml()
    │       │
    │       ├── ConfigLoader.load_and_substitute()     ← loads YAML, replaces ${env}, ${affiliate_suffix}
    │       ├── ConfigMerger.merge_with_defaults()      ← merges table config with layer_defaults
    │       ├── TableNameResolver.apply_user_prefix()   ← prepends user prefix for local dev
    │       ├── SourcePathBuilder.build_source_path()   ← builds S3/Delta path per layer
    │       └── SpecFactory.create_spec()               ← creates reader-specific spec (JSONSpec)
    │       │
    │       └── Returns fully resolved PipelineConfig
    │
    ├── StreamingPipelineCoordinator(config)
    │       │
    │       ├── ReaderFactory.create_reader()         ← json → JSONCloudFilesReader
    │       │                                            streaming_table → StreamingTableReader
    │       │
    │       ├── TransformerFactory.create_pipeline()  ← builds transformer chain from config list
    │       │
    │       ├── LoaderFactory.create_loader()          ← merge → MergeLoader
    │       │                                             append → AppendLoader
    │       │
    │       └── loader.build_and_register(reader, transformer)
    │               │
    │               ├── StreamingTableBuilder.build_streaming_table()   ← Bronze
    │               │       Registers DLT streaming table from reader source
    │               │
    │               └── StreamingTableBuilder.register_cdc_flow()       ← Silver
    │                       Creates Auto CDC flow from Bronze Change Data Feed
    │
    └── (repeat for next table)
```

---

## Configuration System

### Unified Multi-Table YAML (`tables.conf`)

Each data source has a single YAML file that defines all tables for all layers.

**Structure:**

```yaml
# Global settings (e.g., PrivateAI connection)
privateai:
  privateai_url: "https://..."
  privateai_batch_size: 500

# Defaults applied to all tables in a given layer
layer_defaults:
  bronze:
    reader: json
    loader: merge
    source_prefix: "s3://bucket/path/${env}/..."
    identity: [id]
    transformers:
      - load_timestamp

  silver:
    reader: streaming_table
    loader: merge
    identity: [id]
    read_change_feed: true
    except_column_list: ["_change_type", "_commit_version", "_commit_timestamp"]
    stored_as_scd_type: 1
    transformers:
      - load_timestamp
      - batch_privateai_scrubber

# Per-table definitions
tables:
  - table: follow_up_prompts_${affiliate_suffix}
    sequence_by: updated_at
    bronze: {}                    # inherits all bronze defaults
    silver:
      transformers_extend:        # adds to default transformer list
        - redaction
      redaction:
        - name: {"condition": null, "redaction_value": "[redacted]"}

  - table: follow_up_attempts_${affiliate_suffix}
    sequence_by: updated_at
    bronze: {}
    silver: {}
```

### Configuration Precedence

```
table-level config  >  layer-specific config  >  layer_defaults
```

`ConfigMerger` handles this resolution. Table-level values override layer-specific, which override
layer defaults. The `transformers_extend` key appends to the default transformer list rather
than replacing it.

### Environment Variable Substitution

`ConfigLoader.apply_environment_substitution()` replaces `${var}` placeholders in YAML content
before parsing. Standard variables:

| Variable | Source | Example |
|----------|--------|---------|
| `${env}` | DLT pipeline Spark config | `stage` |
| `${affiliate_suffix}` | DLT pipeline Spark config | `ctl` |
| `${bundle_env}` | DAB variable | `stage` |
| `${user_prefix}` | DAB variable (local dev only) | `amaramaldo_` |

### Table Name Resolution

`TableNameResolver` applies the user prefix for local development isolation:

| Mode | Input | Output |
|------|-------|--------|
| Normal (CI/CD) | `follow_up_prompts_ctl` | `follow_up_prompts_ctl` |
| Local dev | `follow_up_prompts_ctl` | `amaramaldo_follow_up_prompts_ctl` |

The prefix is set via the `user_prefix` DAB variable, which is `${workspace.current_user.short_name}_`
in `dev_local` targets and empty in CI/CD targets.

---

## Readers

All readers extend `BaseReader` and are instantiated by `ReaderFactory`.

### `JSONCloudFilesReader` (Bronze)

- **Config key:** `reader: json`
- **Source:** S3 paths via Spark Auto Loader (`cloudFiles`)
- **Features:**
  - Auto-schema inference with schema evolution
  - Rescued data column (`_rescued_data`) for malformed records
  - Adds `last_modified_time` from file metadata
  - Multiline JSON support
- **Source path example:** `s3://hermes-preprod-us-east-1-ctl-stage-redpanda-ingest-raw/ctl-stage-cdc/public/follow_up_prompts_ctl/`

### `StreamingTableReader` (Silver)

- **Config key:** `reader: streaming_table`
- **Source:** Bronze Delta streaming tables
- **Features:**
  - Reads via Change Data Feed (CDF) when `read_change_feed: true`
  - CDF captures `_change_type`, `_commit_version`, `_commit_timestamp`
  - `except_column_list` filters out CDF metadata before Silver processing

---

## Transformers

All transformers extend `BaseTransformer` and are chained by `TransformerFactory` into a
`TransformerPipeline`. Each transformer receives a DataFrame and returns a transformed DataFrame.

| Transformer | Config Key | Purpose |
|-------------|------------|---------|
| `LoadTimestampTransformer` | `load_timestamp` | Adds `load_ts` column with current UTC timestamp |
| `TypeCastTransformer` | `type_cast` | Casts columns to specified types |
| `FieldRedactionTransformer` | `redaction` | Redacts fields based on conditions |
| `BatchPrivateAIScrubberTransformer` | `batch_privateai_scrubber` | PII scrubbing via PrivateAI REST API |
| `DecryptionTransformer` | `decryption` | Decrypts encrypted columns |
| `VRDTransformer` | `vrd_filter` | VRD (Vulnerability & Risk Detection) filtering |
| `TrimPhoneTransformer` | `phone_trim` | Phone number normalization |
| `LowercaseColumnsTransformer` | `lowercase_columns` | Lowercases all column names |

### Transformer Ordering

Transformers execute in the order listed in the config. The `transformers_extend` key in a table
definition appends to the layer default list:

```yaml
# layer_defaults.silver.transformers: [load_timestamp, batch_privateai_scrubber]
# table.silver.transformers_extend: [redaction]
# Resolved order: [load_timestamp, batch_privateai_scrubber, redaction]
```

---

## Loaders

All loaders extend `BaseLoader` and are instantiated by `LoaderFactory`.

### `MergeLoader`

- **Config key:** `loader: merge` (also `dlt_merge`, `streaming`, `cdc`)
- **Bronze:** Registers a DLT streaming table via `StreamingTableBuilder.build_streaming_table()`
- **Silver:** Creates an Auto CDC flow via `StreamingTableBuilder.register_cdc_flow()` using
  `dlt.create_auto_cdc_flow()` with:
  - `keys`: primary key columns (from `identity` config)
  - `sequence_by`: ordering column (e.g., `updated_at`)
  - `stored_as_scd_type`: 1 (latest state only)
  - `except_column_list`: CDF metadata columns to exclude

### `AppendLoader`

- **Config key:** `loader: append` (also `dlt_append`)
- Simpler write mode — appends all incoming records without deduplication

---

## Data Flow: Chimera CDC Pipeline

### Bronze

```
S3 (Redpanda-ingested raw JSON)
    ↓
    │  Source: s3://hermes-preprod-us-east-1-ctl-{env}-redpanda-ingest-raw/
    │          ctl-{env}-cdc/public/{table_name}/
    │
JSONCloudFilesReader (Auto Loader)
    ↓
    │  Auto-schema inference, rescued data column
    │
LoadTimestampTransformer
    ↓
    │  Adds load_ts column
    │
MergeLoader → StreamingTableBuilder.build_streaming_table()
    ↓
Bronze Delta Table
    Catalog: ctl_{bundle_env}_bronze
    Schema:  chimeradb
    Table:   follow_up_prompts_{affiliate_suffix}
```

### Silver

```
Bronze Delta Table (with Change Data Feed enabled)
    ↓
StreamingTableReader (reads CDF stream)
    ↓
    │  Captures _change_type, _commit_version, _commit_timestamp
    │
LoadTimestampTransformer → BatchPrivateAIScrubberTransformer → [optional: RedactionTransformer]
    ↓
MergeLoader → StreamingTableBuilder.register_cdc_flow()
    ↓
    │  dlt.create_auto_cdc_flow():
    │    keys: [id]
    │    sequence_by: updated_at
    │    stored_as_scd_type: 1
    │    except_column_list: [_change_type, _commit_version, _commit_timestamp]
    │
Silver Delta Table (SCD Type 1)
    Catalog: ctl_{bundle_env}_silver
    Schema:  chimeradb
    Table:   follow_up_prompts_{affiliate_suffix}
```

---

## Pipeline Definitions

### Chimera (`src/pipeline_framework/pipelines/chimera/`)

Two independent DLT pipelines, both running in continuous mode:

| Pipeline | Catalog | Layer | Mode |
|----------|---------|-------|------|
| `chimeradb_bronze_dlt_pipeline` | `ctl_{bundle_env}_bronze` | Bronze | Continuous |
| `chimeradb_silver_dlt_pipeline` | `ctl_{bundle_env}_silver` | Silver | Continuous |

Defined in `pipelines.yml`, both pipelines:
- Use `ADVANCED` edition
- Run as the Chimera service principal (`${var.run_as_chimera_sp}`)
- Include the Alchemy wheel + public wheels (pycryptodome, phonenumbers) as library dependencies
- Pass config through Spark configuration: `config_path`, `layer`, `env`, `affiliate_suffix`, `user_prefix`

### Tables

Currently two tables are in production:

| Table | Sequence By | Bronze Transformers | Silver Transformers |
|-------|-------------|--------------------|--------------------|
| `follow_up_prompts_{affiliate_suffix}` | `updated_at` | `load_timestamp` | `load_timestamp`, `batch_privateai_scrubber`, `redaction` |
| `follow_up_attempts_{affiliate_suffix}` | `updated_at` | `load_timestamp` | `load_timestamp`, `batch_privateai_scrubber` |

### Future Data Sources

- **Salesforce** (`pipelines/salesforce/`): Pipeline definition exists, WIP
- **Alchemer** (`pipelines/alchemer/`): Pipeline definition exists, WIP

---

## Utilities (`src/utils/`)

| Module | Purpose |
|--------|---------|
| `datadog_event_hook.py` | Sends pipeline lifecycle events (start, success, failure) to Datadog. Retrieves API key from AWS Secrets Manager (prod/stage) or Databricks secret scope (dev). |
| `secret_manager.py` | Unified secret retrieval from AWS Secrets Manager or Databricks secret scopes. Auto-detects environment. |
| `decrypt_strategy.py` | Handles column-level decryption for encrypted source data |
| `delta_utils.py` | Delta table utility functions |
| `reprocessing_manager.py` | Manages table reprocessing from quarantine/staging tables |
| `exception_handler.py` | Centralized exception handling |
| `scrubber/privateai_rest_api_scrubber.py` | PrivateAI REST API client for PII detection and scrubbing |
| `scrubber/privateai_config_utils.py` | PrivateAI configuration helpers |
| `scrubber/privateai_utils.py` | PrivateAI utility functions |

---

## Key Classes

### `PipelineConfig` (`config/pipeline_config.py`)

Central dataclass that holds all resolved configuration for a single table + layer combination.
Built via `PipelineConfig.from_unified_yaml()` which orchestrates the full config resolution chain.

**Key fields:**
- `table`, `catalog`, `schema` — target table identity
- `reader`, `source_path` — how to read data
- `transformers` — ordered list of transformer names
- `loader`, `loader_config` — how to write data
- `primary_keys`, `sequence_by` — CDC keys
- `read_change_feed`, `stored_as_scd_type`, `except_column_list` — CDC behavior
- `json_spec` — reader-specific configuration
- Transformer configs: `batch_privateai_scrubber`, `redaction_config`, `type_cast`, etc.

### `StreamingPipelineCoordinator` (`pipeline_coordinator.py`)

Orchestrates the read → transform → load flow for a single table. Instantiated with a
`PipelineConfig`, then `run()` creates the reader, transformer chain, and loader via factories,
and executes the pipeline.

### `StreamingTableBuilder` (`loader/streaming_table_builder.py`)

Handles DLT-specific operations:
- `build_streaming_table()` — registers a DLT streaming table from a reader source
- `register_cdc_flow()` — creates a DLT Auto CDC flow from a Bronze CDF stream
