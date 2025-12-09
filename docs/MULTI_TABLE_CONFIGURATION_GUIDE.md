# Multi-Table Configuration Guide

## Overview

### The Problem: Configuration Sprawl

When managing data pipelines across bronze and silver layers, a naive approach leads to **configuration sprawl**:

- **Duplicate Definitions**: Same table configured twice (once for bronze, once for silver)
- **100+ Tables = 200+ Entries**: ChimeraDB has 100+ tables → 200+ separate configurations
- **Multiple Data Sources**: Adding PhoenixDB means another 200+ configurations
- **Maintenance Nightmare**: Changing a table's primary key requires updates in 2 places
- **Scattered Files**: Bronze configs in one directory, silver configs in another
- **Error-Prone**: Easy to forget updating one layer when changing the other

**Real Impact**: Adding a new data source with 100 tables meant creating and maintaining 200+ separate YAML blocks across multiple files.

### The Solution: Unified Configuration

Alchemy's pipeline framework uses a **unified YAML-based configuration** pattern that solves these problems:

✅ **Define Once**: Each table configured once with `bronze` and `silver` sections  
✅ **100 Tables = 100 Entries**: No duplication, no sprawl  
✅ **Smart Defaults**: Most tables use empty sections (`bronze: {}`, `silver: {}`)  
✅ **Auto-Generation**: Source paths, primary keys derived from metadata  
✅ **Colocated Files**: All configs for a data source in one directory  
✅ **Environment Agnostic**: Uses `${env}` variable substitution  

**Result**: Adding a new data source with 100 tables = copy one directory, update one file with 100 simple entries.

---

## Architecture Philosophy

### Core Principles

1. **Single Source of Truth** - Each table defined once in `tables.yml`
2. **Smart Defaults** - Common settings inherited from `defaults` section
3. **Auto-Generation** - Source paths, primary keys auto-generated from table metadata
4. **Environment Agnostic** - Uses `${env}` variable substitution for multi-environment support
5. **Minimal Configuration** - Only specify what's different from defaults

### Why This Approach?

✅ **DRY** - Define each table once (not twice for bronze+silver)  
✅ **Scalable** - Adding 100 tables = 100 entries (not 200)  
✅ **Simple** - Empty `bronze: {}` and `silver: {}` sections inherit all defaults  
✅ **Consistent** - Same structure for all data sources  
✅ **Maintainable** - Copy entire directory to add new data source  

---

## File Structure

```
src/pipeline_framework/pipelines/
└── chimera/
    ├── tables.yml              # Unified table definitions (data file)
    ├── bronze_pipeline.yml     # DAB resource for bronze pipeline
    ├── silver_pipeline.yml     # DAB resource for silver pipeline
    └── chimeradb_etl_job.yml  # DAB resource for orchestration job
```

**To add a new data source:** Copy `chimera/` directory → rename → update `tables.yml`

---

## Unified Table Configuration

### File: `src/pipeline_framework/pipelines/chimera/tables.yml`

```yaml
---
# Unified table configuration for ChimeraDB source
# Used by BOTH bronze and silver pipelines

# ============================================================================
# PIPELINE DEFAULTS
# ============================================================================

layer_defaults:
  bronze:
    reader: json
    loader: merge
    source_prefix: s3://redpanda-ingest-raw/public/
    identity: [id]
    transformers:
      - load_timestamp
      - vrd_filter
  
  silver:
    reader: streaming_table
    loader: merge
    source_catalog: ctl_${env}_bronze
    source_schema: chimeradb
    identity: [id]
    transformers:
      - load_timestamp

# ============================================================================
# TABLE DEFINITIONS
# ============================================================================

tables:
  - table: callers
    sequence_by: enqueue_time
    bronze: {}
    silver:
      transformers_extend:
        - type_cast
      type_cast:
        enqueue_time: timestamp
  
  - table: counselors
    bronze: {}
    silver: {}
  
  - table: queue_entries
    sequence_by: assign_time
    bronze: {}
    silver: {}
```

### Key Concepts

#### 1. **Layer Defaults Section**
- `layer_defaults.bronze` and `layer_defaults.silver` define common settings
- Tables inherit these unless they override
- Default `identity: [id]` is set at layer level (can be overridden per table)

#### 2. **Auto-Generation**
- **Bronze source_path**: `{source_prefix}{table}` → `s3://redpanda-ingest-raw/public/callers`
- **Silver source_path**: `{source_catalog}.{source_schema}.{table}` → `ctl_dev_bronze.chimeradb.callers`
- **Primary keys**: Inherited from `layer_defaults.identity` or table-level `identity`
- **Sequence_by**: Wrapped in list if provided as string

#### 3. **Environment Substitution**
- `${env}` in YAML is replaced at runtime
- Set via DAB: `env: ${bundle.target}` → resolves to `dev`, `stg`, or `prod`

#### 4. **Empty Sections**
- `bronze: {}` and `silver: {}` = "use all defaults"
- This is the most common pattern for standard tables

---

## Adding Tables

### Simple Table (Most Common)

```yaml
- table: new_table_name
  sequence_by: updated_at
  bronze: {}
  silver: {}
```

That's it! This creates:
- Bronze: Reads from `s3://redpanda-ingest-raw/public/new_table_name`, uses default `identity: [id]`
- Silver: Reads from `ctl_dev_bronze.chimeradb.new_table_name`, CDC merge on `id` + `updated_at`

**Note:** `identity: [id]` is inherited from `layer_defaults`, so you don't need to specify it unless your table uses a different primary key.

### Table with Transformations

```yaml
- table: sensitive_table
  sequence_by: updated_at
  
  bronze:
    otherproperties:
      vrd_filters:
        - user_id: "F.col('user_id').isin(vrd_user_ids)"
  
  silver:
    transformers_extend:
      - type_cast
    type_cast:
      created_at: timestamp
      updated_at: timestamp
    otherproperties:
      vrd_filters:
        - user_id: "F.col('user_id').isin(vrd_user_ids)"
```

**Note:** 
- Use `transformers_extend` to add transformers beyond defaults
- `vrd_filters` go in `otherproperties` section
- Decryption and PII scrubbing transformers are not yet implemented (coming soon)

### Table with Custom Source Path

```yaml
- table: special_table
  identity: [id]
  sequence_by: updated_at
  
  bronze:
    source_path: s3://different-bucket/path/to/data  # Override auto-generated path
  
  silver: {}
```

---

## DAB Pipeline Resources

### Bronze Pipeline: `bronze_pipeline.yml`

```yaml
resources:
  pipelines:
    chimeradb_bronze_dlt_pipeline:
      name: chimeradb-bronze-dlt-pipeline
      catalog: ctl_${bundle.target}_bronze
      schema: chimeradb
      serverless: true
      edition: ADVANCED
      libraries:
        - file:
            path: ${workspace.file_path}/src/pipeline_framework/pipeline_entry.py
      configuration:
        bundle.sourcePath: ${workspace.file_path}
        config_path: ${workspace.file_path}/src/pipeline_framework/pipelines/chimera/tables.yml
        layer: bronze              # Tells pipeline_entry.py to build bronze configs
        env: ${bundle.target}      # Resolves to dev/stg/prod
```

### Silver Pipeline: `silver_pipeline.yml`

```yaml
resources:
  pipelines:
    chimeradb_silver_dlt_pipeline:
      name: chimeradb-silver-dlt-pipeline
      catalog: ctl_${bundle.target}_silver
      schema: chimeradb
      serverless: true
      edition: ADVANCED
      libraries:
        - file:
            path: ${workspace.file_path}/src/pipeline_framework/pipeline_entry.py
      configuration:
        bundle.sourcePath: ${workspace.file_path}
        config_path: ${workspace.file_path}/src/pipeline_framework/pipelines/chimera/tables.yml
        layer: silver              # Tells pipeline_entry.py to build silver configs
        env: ${bundle.target}      # Resolves to dev/stg/prod
```

### ETL Job: `chimeradb_etl_job.yml`

```yaml
resources:
  jobs:
    chimeradb_etl_job:
      name: chimeradb-etl-job
      tasks:
        - task_key: bronze_pipeline
          pipeline_task:
            pipeline_id: ${resources.pipelines.chimeradb_bronze_dlt_pipeline.id}
        
        - task_key: silver_pipeline
          depends_on:
            - task_key: bronze_pipeline
          pipeline_task:
            pipeline_id: ${resources.pipelines.chimeradb_silver_dlt_pipeline.id}
```

---

## How It Works

### 1. Deployment
```bash
databricks bundle deploy --target dev
```
- DAB resolves `${bundle.target}` → `dev`
- Uploads `tables.yml` and `pipeline_entry.py` to workspace
- Creates bronze and silver pipelines with proper configuration

### 2. Runtime Execution

**Bronze Pipeline:**
```python
# pipeline_entry.py receives:
config_path = ".../tables.yml"
layer = "bronze"
env = "dev"

# Loads YAML and substitutes ${env} → "dev"
config = load_yaml_config(config_path, env)

# For each table in config['tables']:
for table_def in tables:
    table_config = build_table_config(table_def, layer_defaults['bronze'], 'bronze')
    # Result for 'callers':
    {
        'table': 'callers',
        'source_path': 's3://redpanda-ingest-raw/public/callers',
        'primary_keys': ['id'],
        'sequence_by': ['enqueue_time'],
        'reader': 'json',
        'loader': 'merge',
        'transformers': ['load_timestamp', 'vrd_filter']
    }
    
    coordinator = StreamingPipelineCoordinator(config=table_config)
    coordinator.run()  # Creates DLT table
```

**Silver Pipeline:**
```python
# pipeline_entry.py receives:
layer = "silver"
env = "dev"

# For 'callers' table:
{
    'table': 'callers',
    'source_path': 'ctl_dev_bronze.chimeradb.callers',  # Auto-generated
    'primary_keys': ['id'],                               # From layer_defaults.identity
    'sequence_by': ['enqueue_time'],                      # Wrapped in list
    'reader': 'streaming_table',
    'loader': 'merge',
    'transformers': ['load_timestamp', 'type_cast']
}
```

---

## Scaling to 100+ Tables

### Step 1: Bulk Add Tables

```yaml
tables:
  # Existing 3 tables...
  
  # Add 10 more in one go
  - table: messages
    sequence_by: sent_at
    bronze: {}
    silver: {}
  
  - table: conversations
    sequence_by: updated_at
    bronze: {}
    silver: {}
  
  - table: users
    sequence_by: last_login
    bronze: {}
    silver: {}
  
  # ... 7 more tables
```

### Step 2: Deploy

```bash
databricks bundle deploy --target dev
```

### Step 3: Run

```bash
# Bronze processes all 13 tables in parallel
databricks bundle run chimeradb_bronze_dlt_pipeline --target dev

# Silver processes all 13 tables with CDC
databricks bundle run chimeradb_silver_dlt_pipeline --target dev
```

**DLT automatically:**
- ✅ Parallelizes independent tables
- ✅ Manages cluster resources
- ✅ Handles checkpointing and recovery
- ✅ Tracks data lineage

---

## Adding a New Data Source

### Example: PhoenixDB

**Step 1:** Copy directory
```bash
cp -r src/pipeline_framework/pipelines/chimera src/pipeline_framework/pipelines/phoenix
```

**Step 2:** Update `tables.yml`
```yaml
layer_defaults:
  bronze:
    reader: json
    loader: merge
    source_prefix: s3://phoenix-raw-data/public/  # Change S3 path
    identity: [id]
    transformers:
      - load_timestamp
      - vrd_filter
  
  silver:
    reader: streaming_table
    loader: merge
    source_catalog: ctl_${env}_bronze
    source_schema: phoenixdb                       # Change schema name
    identity: [id]
    transformers:
      - load_timestamp

tables:
  - table: phoenix_users
    identity: [user_id]  # Override default [id] with different primary key
    sequence_by: modified_at
    bronze: {}
    silver: {}
  
  # ... add all phoenix tables
```

**Step 3:** Update DAB files
```yaml
# bronze_pipeline.yml
name: phoenixdb-bronze-dlt-pipeline
schema: phoenixdb
config_path: .../pipelines/phoenix/tables.yml

# silver_pipeline.yml  
name: phoenixdb-silver-dlt-pipeline
schema: phoenixdb
config_path: .../pipelines/phoenix/tables.yml

# etl_job.yml
name: phoenixdb-etl-job
```

**Step 4:** Update `databricks.yml`
```yaml
include:
  - src/pipeline_framework/pipelines/chimera/*.yml
  - src/pipeline_framework/pipelines/phoenix/*.yml  # Add this
```

**Step 5:** Deploy
```bash
databricks bundle deploy --target dev
```

Done! You now have independent pipelines for ChimeraDB and PhoenixDB.

---
