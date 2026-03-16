# Pipeline Framework Onboarding Guide

**Version:** 2.0 (Post-Refactoring)  
**Last Updated:** 2026-02-07  
**For:** New team members and contributors

---

## Overview

The Alchemy pipeline framework is a **configuration-driven system** for building data ingestion and transformation pipelines on Databricks. It follows the **Bronze-Silver-Gold medallion architecture** pattern and is designed to scale to 30+ data sources.

---

## Quick Start: How the Pipeline Works

### 1. You Define: Multi-Table YAML Configuration

Create a `tables.yml` file that describes your data sources:

```yaml
# Configuration for both bronze and silver layers
layer_defaults:
  bronze:
    reader: json
    loader: merge
    source_prefix: s3://my-bucket/raw/
    identity: [id]
    transformers:
      - load_timestamp
  
  silver:
    reader: streaming_table
    loader: merge
    source_catalog: dev_bronze
    source_schema: myapp
    identity: [id]
    transformers:
      - load_timestamp
      - type_cast

tables:
  - table: users
    identity: [user_id]
    sequence_by: updated_at
    bronze: {}
    silver:
      transformers_extend:
        - redaction
      redaction:
        - column: email
          method: hash

  - table: events
    bronze: {}
    silver: {}
```

### 2. Framework Builds: PipelineConfig Objects

The framework uses `PipelineConfig.from_unified_yaml()` to build configurations:

```python
from pipeline_framework.config.pipeline_config import PipelineConfig

# For each table, build its config for the specified layer
config = PipelineConfig.from_unified_yaml(
    yaml_path="tables.yml",
    table_name="users",        # Which table to process
    layer="bronze",             # Which layer (bronze/silver)
    env="prod",                 # Environment for variable substitution
    user_prefix=None,           # Optional: prefix for local dev
    spark=spark
)

# Result: A fully configured PipelineConfig object with:
# - Reader settings (JSON from S3)
# - Loader settings (merge with primary_keys)
# - Transformers (load_timestamp)
# - Source path (s3://my-bucket/raw/users)
# - All merged configuration
```

### 3. Coordinator Executes: Read → Transform → Load

```python
from pipeline_framework.pipeline_coordinator import StreamingPipelineCoordinator

# Create coordinator with the config
coordinator = StreamingPipelineCoordinator(config=config, spark=spark)

# Execute the pipeline
coordinator.run()
```

**What happens inside `coordinator.run()`:**
1. **Reader**: Reads data from source (S3, Delta, Streaming Tables, etc.)
2. **Transformer Pipeline**: Applies transformations in sequence
3. **Loader**: Writes data to target (merge/append to Delta)

---

## Architecture: The Big Picture

```
┌─────────────────────────────────────────────────────────────┐
│                      tables.yml                              │
│           (Multi-table unified YAML config)                  │
└──────────────────────┬──────────────────────────────────────┘
                       │
                       ↓
┌──────────────────────────────────────────────────────────────┐
│           PipelineConfig.from_unified_yaml()                 │
│                                                               │
│  Uses internally:                                             │
│  • ConfigLoader: YAML + env substitution                     │
│  • TableNameResolver: User prefix handling                   │
│  • SourcePathBuilder: Layer-specific paths                   │
│  • ConfigMerger: Config precedence & merging                 │
└──────────────────────┬───────────────────────────────────────┘
                       │
                       ↓
              ┌────────────────┐
              │ PipelineConfig │  ← Single config object per table
              └────────┬───────┘
                       │
                       ↓
┌──────────────────────────────────────────────────────────────┐
│         StreamingPipelineCoordinator.run()                   │
│                                                               │
│  1. Create Reader (via ReaderFactory)                        │
│  2. Create Transformer Pipeline (via TransformerFactory)     │
│  3. Create Loader (via LoaderFactory)                        │
│  4. Execute: Read → Transform → Load                         │
└──────────────────────────────────────────────────────────────┘
                       │
                       ↓
                  Delta Table
```

---

## Key Concepts

### 1. Configuration Precedence

When the same setting appears in multiple places, this is the priority:

```
table-level > layer-specific > layer-defaults
```

**Example:**
```yaml
layer_defaults:
  bronze:
    identity: [id]           # Priority 3: Lowest

tables:
  - table: users
    identity: [user_id]      # Priority 1: Highest (WINS)
    bronze:
      identity: [id, email]  # Priority 2: Medium
```

Result: `primary_keys = [user_id]`

### 2. Transformers Extension

Use `transformers_extend` to ADD transformers to defaults (not replace):

```yaml
layer_defaults:
  silver:
    transformers:
      - load_timestamp        # Always included

tables:
  - table: users
    silver:
      transformers_extend:
        - type_cast           # Added to defaults
        - redaction           # Added to defaults
```

Result: `transformers = [load_timestamp, type_cast, redaction]`

### 3. User Prefix (Local Development)

When developing locally, prefix table names with your firstname:

```python
config = PipelineConfig.from_unified_yaml(
    yaml_path="tables.yml",
    table_name="users",
    layer="bronze",
    user_prefix="john.doe@example.com"  # Your email
)

# Result: table name becomes "john_users"
# Purpose: Isolate your dev data from others
```

### 4. Environment Substitution

Use `${env}` in YAML for environment-specific values:

```yaml
layer_defaults:
  bronze:
    source_prefix: s3://alchemy-${env}/raw/
    # ${env} = "dev" → s3://alchemy-dev/raw/
    # ${env} = "prod" → s3://alchemy-prod/raw/
```

---

## Configuration Model

Each data source is described by a **single `tables.conf`** file. There are no per-environment variants of this file — environment differences are resolved at runtime through variable interpolation.

### File Layout

```
src/pipeline_framework/pipelines/<source>/
├── pipelines.yml      ← Databricks pipeline definitions (bronze + silver)
└── tables.conf        ← Single unified table config for ALL environments
```

### Variable Interpolation Flow

Two variables are injected into `tables.conf` at runtime by `ConfigLoader.apply_environment_substitution`:

| Variable | Set In | Purpose |
|---|---|---|
| `${env}` | `pipelines.yml` → `env: ${var.bundle_env}` | Resolves S3 bucket paths, catalog names |
| `${affiliate_suffix}` | `pipelines.yml` → `affiliate_suffix: ${var.affiliate_suffix}` | Resolves Chimera source table name suffix |

Both substitutions are plain string replacements across the entire raw YAML before it is parsed — so they work anywhere in the file, including in `table:` name fields.

### affiliate_suffix Per Environment

`affiliate_suffix` is declared once in `databricks.yml` and overridden in each `environments/*.yml`:

```
databricks.yml              default: ctl
  environments/dev.yml        affiliate_suffix: dedryrun
  environments/dev_local.yml  affiliate_suffix: dedryrun
  environments/stage.yml      affiliate_suffix: ctl
  environments/prod.yml       affiliate_suffix: ctl
  environments/external_contractors_v4c.yml        affiliate_suffix: dedryrun
  environments/external_contractors_v4c_local.yml  affiliate_suffix: dedryrun
```

| Target | `bundle_env` | `affiliate_suffix` | Example resolved table |
|---|---|---|---|
| `dev` / `dev_local` | `dev` | `dedryrun` | `follow_up_prompts_dedryrun` |
| `stage` | `stage` | `ctl` | `follow_up_prompts_ctl` |
| `prod` | `prod` | `ctl` | `follow_up_prompts_ctl` |
| `external_contractors_v4c` | `external_contractors_v4c` | `dedryrun` | `follow_up_prompts_dedryrun` |

### tables.conf Structure

```yaml
---
# Optional: Private AI configuration (Chimera-specific)
privateai:
  privateai_url: "https://..."
  privateai_config: ...
  privateai_batch_size: 500

# Pipeline-wide defaults for bronze and silver layers.
# Individual tables inherit these and can override selectively.
layer_defaults:
  bronze:
    reader: json
    loader: merge
    source_prefix: s3://...-ctl-${env}-redpanda-ingest-raw/ctl-${env}-cdc/public/
    identity: [id]
    transformers:
      - load_timestamp

  silver:
    reader: streaming_table
    loader: merge
    source_catalog: ctl_${env}_bronze
    source_schema: chimeradb
    identity: [id]
    read_change_feed: true
    stored_as_scd_type: 1
    transformers:
      - load_timestamp
      - batch_privateai_scrubber

# One entry per table. ${affiliate_suffix} resolves at runtime.
tables:
  - table: follow_up_prompts_${affiliate_suffix}
    sequence_by: updated_at
    bronze: {}            # inherits all layer_defaults.bronze
    silver:               # extends layer_defaults.silver
      transformers_extend:
        - redaction
      redaction:
        - name: {condition: null, redaction_value: "[redacted]"}

  - table: follow_ups_${affiliate_suffix}
    sequence_by: updated_at
    bronze: {}
    silver: {}
```

### Adding a New Chimera Table

A single entry in `tables.conf` — no other files need to change:

```yaml
- table: my_new_table_${affiliate_suffix}
  sequence_by: updated_at
  bronze: {}
  silver: {}
```

The framework resolves `${affiliate_suffix}` for every target environment automatically.

### Adding a New Data Source (Non-Chimera)

Create a new `tables.conf` alongside a new `pipelines.yml` under `src/pipeline_framework/pipelines/<source>/`. Thread any source-specific variables through `pipelines.yml` the same way `affiliate_suffix` is threaded for Chimera. There is no requirement for per-environment config files.

---

## How to Add a New Data Source

### Step 1: Add Table to tables.yml

```yaml
tables:
  - table: my_new_table
    identity: [record_id]
    sequence_by: timestamp
    bronze:
      reader: json
      source_path: s3://bucket/my-data/
      otherproperties:
        json:
          options:
            multiLine: true
    silver:
      transformers_extend:
        - type_cast
      type_cast:
        timestamp: timestamp
        amount: decimal(10,2)
```

### Step 2: That's It!

The pipeline framework automatically:
- ✅ Loads your config
- ✅ Creates appropriate reader
- ✅ Applies transformations
- ✅ Writes to Delta

No code changes needed. Configuration-driven.

---

## Entry Point: pipeline_entry.py

This is the **orchestrator** - it loops through tables and runs pipelines:

```python
# Called from Databricks Asset Bundle (DAB)
def main(config_path, layer, env, user_prefix, spark):
    # Load YAML to get table list
    loader = ConfigLoader()
    config = loader.load_and_substitute(config_path, {"env": env})
    
    # Process each table
    for table_def in config.get("tables", []):
        # Build PipelineConfig
        pipeline_config = PipelineConfig.from_unified_yaml(
            yaml_path=config_path,
            table_name=table_def["table"],
            layer=layer,
            env=env,
            user_prefix=user_prefix,
            spark=spark
        )
        
        # Run pipeline
        coordinator = StreamingPipelineCoordinator(
            config=pipeline_config, 
            spark=spark
        )
        coordinator.run()
```

**Key Point:** `pipeline_entry.py` is THIN - it just loops and delegates. All logic is in the config modules and coordinator.

---

## Module Responsibilities

### ConfigLoader
- **What**: Loads YAML files and substitutes environment variables
- **When to use**: When you need to load/parse YAML with env vars
- **Example**: `loader.load_and_substitute("config.yml", {"env": "prod"})`

### TableNameResolver
- **What**: Handles user prefix for table names (local dev isolation)
- **When to use**: When applying user prefixes to table names
- **Example**: `resolver.apply_user_prefix("users", "john.doe@example.com")` → `"john_users"`

### SourcePathBuilder
- **What**: Builds source paths based on layer (bronze from S3, silver from Delta)
- **When to use**: When constructing source paths for readers
- **Example**: Bronze → `s3://bucket/table`, Silver → `catalog.schema.table`

### ConfigMerger
- **What**: Merges configurations with proper precedence rules
- **When to use**: When combining table, layer, and default configs
- **Key methods**:
  - `merge_with_defaults()`: Base merging
  - `resolve_primary_keys()`: Identity resolution with precedence
  - `merge_transformers()`: List merging without duplicates

### PipelineConfig
- **What**: Central configuration object that holds ALL pipeline settings
- **When to use**: Always - it's the main config container
- **How to create**: `PipelineConfig.from_unified_yaml(...)`

### StreamingPipelineCoordinator
- **What**: Orchestrates the pipeline execution (read → transform → load)
- **When to use**: To execute a configured pipeline
- **Example**: `StreamingPipelineCoordinator(config=pipeline_config, spark=spark).run()`

---

## CI/CD Workflow

### Overview

The Alchemy pipeline framework uses **Databricks Asset Bundles (DAB)** deployed via GitHub Actions. The CI/CD workflow follows these stages:

1. **Build & Publish Wheels** → 2. **Run Tests** → 3. **Deploy to Databricks**

### Deployment Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                      GitHub Actions Trigger                      │
│              (Push to dev/stg/prod or Manual)                   │
└──────────────────────┬──────────────────────────────────────────┘
                       │
                       ↓
┌──────────────────────────────────────────────────────────────────┐
│                  Stage 1: Publish Wheels                         │
│                                                                   │
│  1. publish-public-wheels (dependencies)                         │
│     └─> Upload to Unity Catalog Volume:                          │
│         /Volumes/ctl_${env}_silver/chimeradb/external_libraries/ │
│                                                                   │
│  2. publish-private-wheel (alchemy package)                      │
│     └─> Build wheel with: uv build --wheel                       │
│     └─> Upload to Unity Catalog Volume                           │
└──────────────────────┬───────────────────────────────────────────┘
                       │
                       ↓
┌──────────────────────────────────────────────────────────────────┐
│                  Stage 2: Run Tests                              │
│                                                                   │
│  - Unit tests with pytest                                        │
│  - Tests run in 2-3 minutes                                      │
│  - Uses local PySpark (not remote Databricks Connect)            │
└──────────────────────┬───────────────────────────────────────────┘
                       │
                       ↓
┌──────────────────────────────────────────────────────────────────┐
│                  Stage 3: Deploy Bundle                          │
│                                                                   │
│  1. Get Databricks credentials from AWS Secrets Manager          │
│  2. Build wheel: uv build --wheel                                │
│  3. Sync source files to workspace:                              │
│     /Workspace/Shared/.bundle/alchemy/${target}/files/           │
│  4. Deploy with: databricks bundle deploy -t ${target}           │
│     - Creates/updates DLT pipelines                              │
│     - Sets permissions for service principals                    │
│     - Deploys wheel to Unity Catalog Volume                      │
└──────────────────────────────────────────────────────────────────┘
```

### Environment Configuration

The project uses environment-specific YAML files for configuration:

| Environment | Target | Deployment Path | Permissions |
|-------------|--------|-----------------|-------------|
| **dev** | `dev` | `/Workspace/Shared/.bundle/alchemy/dev/files` | deploy_sp, run_as_chimera_sp/run_as_salesforce_sp, admin_group |
| **dev_local** | `dev_local` | `/Workspace/Users/${user}/.bundle/alchemy/dev/files` | run_as_chimera_sp/run_as_salesforce_sp, admin_group |
| **stg** | `stg` | `/Workspace/Shared/.bundle/alchemy/stg/files` | run_as_chimera_sp/run_as_salesforce_sp, admin_group |
| **prod** | `prod` | `/Workspace/Shared/.bundle/alchemy/prod/files` | admin_user (optional run_as vars) |
| **external_contractors_v4c** | `external_contractors_v4c` | `/Workspace/Shared/.bundle/alchemy/external_contractors_v4c/files` | deploy_sp, run_as_chimera_sp/run_as_salesforce_sp, admin groups |

### Key Configuration Files

#### databricks.yml
Root bundle configuration that defines:
- Global variables (bundle_env, serverless, user_prefix, identity variables)
- Artifact build process: `uv build --wheel`
- Source sync paths: `src/pipeline_framework`
- Includes for pipelines and environments

#### environments/*.yml
Environment-specific configurations:
- **dev.yml**: GitHub Actions deployment to ctl-dev workspace
- **dev_local.yml**: Local development with user-prefixed tables
- **stg.yml**: Staging environment
- **prod.yml**: Production environment
- **external_contractors_v4c.yml**: External contractors workspace

Each environment file defines:
```yaml
variables:
  bundle_env: dev
  bundle_source_path: /Workspace/Shared/.bundle/${bundle.name}/${bundle.target}/files
  serverless: false
  affiliate_suffix: dedryrun   # Chimera source table suffix for this env
  admin_group: databricks-ctl-dev-us-east-1-data-eng
  deploy_sp: b65862f3-146a-4247-80ba-ba2d4f14d5ee
  # identities used to execute pipelines (chimeradb vs salesforce)
  run_as_chimera_sp: 97658637-38e6-4dd8-a891-af56d1c3c91c
  run_as_salesforce_sp: 97658637-38e6-4dd8-a891-af56d1c3c91c

# per-pipeline run_as blocks override any global run_as
resources:
  pipelines:
    chimeradb_bronze_dlt_pipeline:
      run_as:
        service_principal_name: ${var.run_as_chimera_sp}
      permissions: ...
    salesforce_bronze_dlt_pipeline:
      run_as:
        service_principal_name: ${var.run_as_salesforce_sp}
      permissions: ...
```

### Deployment Workflow Details

#### GitHub Actions Workflow (.github/workflows/ctl-dev-deploy.yml)

```yaml
on:
  push:
    branches:
      - dev                      # Auto-deploy when code is pushed to dev
  pull_request:
    branches:
      - dev                      # Validate for PRs to dev
  workflow_dispatch:             # Allow manual deployment

jobs:
  publish-public-wheels:         # Upload dependencies
  publish-private-wheel:         # Build and upload alchemy wheel
  test:                          # Run pytest suite
  deploy-dev:                    # Deploy to Databricks
```

#### Deployment Command

```bash
databricks bundle deploy -t dev --force --auto-approve
```

This command:
1. Validates bundle configuration
2. Builds Python wheel with `uv build --wheel`
3. Syncs source files from `src/pipeline_framework` to workspace
4. Uploads wheel to `/Volumes/ctl_${env}_silver/chimeradb/external_libraries/`
5. Creates/updates DLT pipelines with proper permissions
6. Acquires deployment lock at `/Workspace/Shared/.bundle/alchemy/dev/state/deploy.lock`

### Authentication

**GitHub Actions** uses:
- OIDC authentication with AWS
- Service principal credentials from AWS Secrets Manager
- Secret name format: `${environment}-${region}/${environment}-${region}-github-actions/credentials`

**Service Principals:**
- `deploy_sp`: Manages bundle deployment, has CAN_MANAGE on pipelines
- `run_as_chimera_sp` / `run_as_salesforce_sp`: Identities used by individual pipelines

### Common Deployment Issues & Solutions

#### Issue: "Failed to acquire deployment lock"
**Error:** `access denied: /Workspace/.bundle/alchemy/dev/state/deploy.lock`

**Solution:** Use `/Workspace/Shared/.bundle/` instead of `/Workspace/.bundle/`
- GitHub Actions SP needs permissions to create state files
- Update `bundle_source_path` in environment YAML files

#### Issue: "Only admins can change pipeline owners"
**Root Cause:** Pipeline exists with different owner, service principal can't change ownership

**Solutions:**
1. Delete and recreate: `databricks bundle destroy -t dev --auto-approve`
2. Ensure consistent ownership (all GitHub Actions deployments use same SP)
3. Don't mix local and GitHub Actions deployments to same environment

#### Issue: "File pipeline_entry.py was not found"
**Root Cause:** Source files not synced to workspace

**Solution:** Add sync configuration in databricks.yml:
```yaml
sync:
  paths:
    - src/pipeline_framework
```

#### Issue: "unknown field: _identities"
**Root Cause:** YAML anchors not supported in Databricks bundle configuration

**Solution:** Use Databricks variables instead:
```yaml
# ❌ Bad: YAML anchors
_identities:
  admin_group: &admin_group databricks-ctl-dev-us-east-1-data-eng

# ✅ Good: Databricks variables
variables:
  admin_group: databricks-ctl-dev-us-east-1-data-eng

permissions:
  - group_name: ${var.admin_group}
    level: CAN_MANAGE
```

### Local vs GitHub Actions Deployment

| Aspect | Local Development | GitHub Actions |
|--------|-------------------|----------------|
| **Target** | `dev_local` | `dev` |
| **Path** | `/Workspace/Users/${user}/.bundle/` | `/Workspace/Shared/.bundle/` |
| **Ownership** | User email | Service principal |
| **Serverless** | true | false |
| **User Prefix** | ${workspace.current_user.userName} | "" (none) |
| **Authentication** | Databricks profile/token | AWS Secrets Manager |
| **Trigger** | `databricks bundle deploy -t dev_local` | Push to branch or manual |

### Manual Deployment Commands

```bash
# Deploy to local development
databricks bundle deploy -t dev_local

# Deploy to shared dev (requires permissions)
databricks bundle deploy -t dev

# Destroy deployment (delete pipelines)
databricks bundle destroy -t dev_local --auto-approve

# Validate configuration
databricks bundle validate -t dev

# View deployed resources
databricks bundle resources -t dev
```

### Monitoring Deployments

- **GitHub Actions**: Check workflow runs at https://github.com/CrisisTextLine/alchemy/actions
- **Datadog**: Deployment events tracked via DORA metrics
- **Databricks UI**: View pipelines at workspace → Data Engineering → Delta Live Tables

---

## Testing Your Changes

### Unit Tests

Tests are organized by module:

```bash
# Test config loading
pytest tests/unit/config_loader_test.py

# Test table name resolution
pytest tests/unit/table_name_resolver_test.py

# Test path building
pytest tests/unit/source_path_builder_test.py

# Test config merging
pytest tests/unit/config_merger_test.py

# Test PipelineConfig.from_unified_yaml()
pytest tests/unit/pipeline_config_unified_test.py

# Test entry point orchestration
pytest tests/unit/pipeline_entry_test.py
```

### Writing New Tests

Follow the established pattern:

```python
import tempfile
from pathlib import Path
from pipeline_framework.config.pipeline_config import PipelineConfig

def test_my_config():
    yaml_content = """
layer_defaults:
  bronze:
    reader: json
    identity: [id]

tables:
  - table: my_table
    bronze: {}
"""
    with tempfile.NamedTemporaryFile(mode="w", suffix=".yml", delete=False) as f:
        f.write(yaml_content)
        temp_path = f.name
    
    try:
        config = PipelineConfig.from_unified_yaml(
            yaml_path=temp_path,
            table_name="my_table",
            layer="bronze"
        )
        
        assert config.table == "my_table"
        assert config.primary_keys == ["id"]
    finally:
        Path(temp_path).unlink()
```

---

## Common Patterns

### Pattern 1: Basic Bronze Pipeline

```yaml
tables:
  - table: raw_events
    identity: [event_id]
    sequence_by: event_time
    bronze:
      reader: json
      source_path: s3://bucket/events/
```

### Pattern 2: Silver with Type Casting

```yaml
tables:
  - table: users
    identity: [user_id]
    silver:
      transformers_extend:
        - type_cast
      type_cast:
        created_at: timestamp
        age: integer
```

### Pattern 3: Silver with Data Redaction

```yaml
tables:
  - table: pii_users
    identity: [user_id]
    silver:
      transformers_extend:
        - batch_privateai_scrubber
      batch_privateai_scrubber:
        fields:
          - email
          - phone
```

---

## Debugging Tips

### Issue: Config not loading correctly
**Check:**
1. YAML syntax (use a validator)
2. Environment variable substitution: `${env}` → correct value?
3. File path is absolute or relative to working directory

### Issue: Primary keys missing
**Check:**
1. `identity` is defined somewhere (table, layer, or defaults)
2. Precedence: table > layer > defaults
3. For merge loader, identity is REQUIRED

### Issue: Transformer not applying
**Check:**
1. Transformer in `transformers` list?
2. If using `transformers_extend`, defaults exist?
3. Transformer config key matches transformer name

### Issue: Source path wrong
**Check:**
1. Layer: bronze uses S3, silver uses Delta
2. Explicit `source_path` in config overrides auto-generation
3. User prefix affects table name in path

---

## Migration Notes

### Recent Changes (2026-02-07)

**Removed:**
- ❌ `PipelineConfig.from_yaml()` - Use `from_unified_yaml()` instead
- ❌ `PipelineConfig.from_dict()` - Use `from_unified_yaml()` instead
- ❌ `load_yaml_config()` in pipeline_entry.py - Moved to ConfigLoader
- ❌ `build_table_config()` in pipeline_entry.py - Logic in ConfigMerger
- ❌ `create_table_configs()` in pipeline_entry.py - Not needed

**Single API:**
```python
# OLD (removed)
config = PipelineConfig.from_yaml("single_table.yml")
config = PipelineConfig.from_dict(config_dict)

# NEW (only way)
config = PipelineConfig.from_unified_yaml(
    yaml_path="tables.yml",
    table_name="my_table",
    layer="bronze"
)
```

**All existing YAML configs continue to work** - zero breaking changes.

---

## Best Practices

### 1. Configuration Organization

```yaml
# ✅ Good: Clear structure
layer_defaults:
  bronze:
    reader: json
    loader: merge
    identity: [id]
  silver:
    reader: streaming_table
    loader: merge
    identity: [id]

tables:
  - table: users
    bronze: {}
    silver: {}

# ❌ Bad: Repetition
tables:
  - table: users
    bronze:
      reader: json
      loader: merge
      identity: [id]
    silver:
      reader: streaming_table
      loader: merge
      identity: [id]
```

### 2. Use transformers_extend

```yaml
# ✅ Good: Extend defaults
silver:
  transformers_extend:
    - type_cast

# ❌ Bad: Replace defaults (lose load_timestamp)
silver:
  transformers:
    - type_cast
```

### 3. Layer-Specific Config

```yaml
# ✅ Good: Only override what's different
tables:
  - table: users
    identity: [user_id]
    bronze: {}
    silver:
      transformers_extend:
        - redaction

# ❌ Bad: Duplicate everything
tables:
  - table: users
    bronze:
      identity: [user_id]
      reader: json
      loader: merge
    silver:
      identity: [user_id]
      reader: streaming_table
      loader: merge
      transformers_extend:
        - redaction
```

### 4. Testing

```python
# ✅ Good: Test with temp files
yaml_content = """..."""
with tempfile.NamedTemporaryFile(mode="w", suffix=".yml", delete=False) as f:
    f.write(yaml_content)
    temp_path = f.name

try:
    config = PipelineConfig.from_unified_yaml(...)
    assert config.table == "expected"
finally:
    Path(temp_path).unlink()

# ❌ Bad: Test with real files (coupling)
config = PipelineConfig.from_unified_yaml(
    yaml_path="/path/to/production/tables.yml",  # Don't do this
    ...
)
```

---

## Summary: The Mental Model

1. **You write YAML** describing your data sources and transformations
2. **Framework builds PipelineConfig** objects using `from_unified_yaml()`
3. **Coordinator executes** the pipeline: Read → Transform → Load
4. **Configuration drives everything** - no code changes for new sources

**Key Insight:** The framework is **configuration-driven**. Adding a new data source is editing YAML, not writing code.

---

## Further Reading

For detailed refactoring history and technical decisions:
- `docs/pipeline-framework-assessment.md` - Original problem analysis
- `docs/pipeline-framework-architecture.md` - Detailed architecture
- `docs/deprecated-functions-removal-summary.md` - Cleanup history
- `docs/from_yaml-from_dict-removal-assessment.md` - API simplification

---

## Questions?

**Common questions:**

**Q: Can I use custom transformers?**  
A: Yes! Add your transformer to the transformer factory and reference it in YAML.

**Q: Can I add a new layer (e.g., gold)?**  
A: Yes! Add layer-specific logic to SourcePathBuilder and update your YAML.

**Q: Can I use different readers?**  
A: Yes! JSON and Streaming Table are built-in. Add more via ReaderFactory.

**Q: How do I handle schema evolution?**  
A: Use Delta's schema evolution features. Set `mergeSchema=true` in loader config.

**Q: Can I run multiple tables in parallel?**  
A: Currently sequential. Parallelization can be added in pipeline_entry.py.

---

**Welcome to the Alchemy Pipeline Framework!** 🚀
