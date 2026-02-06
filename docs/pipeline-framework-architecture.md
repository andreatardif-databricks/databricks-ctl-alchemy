# Pipeline Framework Architecture

## Overview

The Alchemy pipeline framework is a modular, configuration-driven system for building data ingestion and transformation pipelines on Databricks. It follows the Bronze-Silver-Gold medallion architecture pattern.

## Recent Refactoring (2026-02-06)

The pipeline framework has been refactored to improve modularity, testability, and maintainability. See [Pipeline Framework Assessment](../pipeline-framework-assessment.md) for detailed analysis and reasoning.

### Key Improvements

- ✅ **Modular Design**: Extracted 4 single-responsibility modules from monolithic entry point
- ✅ **Better Testability**: Each module independently testable with 50+ test cases
- ✅ **Reduced Complexity**: Simplified pipeline_entry.py from 258 to 232 lines
- ✅ **Dead Code Removed**: Eliminated unused imports and overly complex logic
- ✅ **100% Backward Compatible**: All existing configurations and tests continue to work

## Architecture Components

### 1. Configuration Layer (`config/`)

Handles all configuration loading, parsing, and merging operations.

#### ConfigLoader
**Responsibility**: Load and parse YAML configurations with environment variable substitution

```python
from pipeline_framework.config.config_loader import ConfigLoader

loader = ConfigLoader()
config = loader.load_and_substitute("path/to/config.yml", {"env": "prod"})
```

**Features**:
- YAML parsing with error handling
- Environment variable substitution (e.g., `${env}` → `prod`)
- Extensible to support additional variables

#### TableNameResolver
**Responsibility**: Handle table name prefixing for local deployments

```python
from pipeline_framework.config.table_name_resolver import TableNameResolver

resolver = TableNameResolver()
table_name = resolver.apply_user_prefix("callers", "john.doe@example.com")
# Result: "john_callers"
```

**Features**:
- Extract firstname from email addresses
- Apply user prefix for local development
- Handle edge cases (dots, underscores, non-email identifiers)

#### SourcePathBuilder
**Responsibility**: Build source paths for different layers and data sources

```python
from pipeline_framework.config.source_path_builder import SourcePathBuilder

builder = SourcePathBuilder()
path = builder.build_source_path(
    layer="bronze",
    table_name="callers",
    layer_config={},
    layer_defaults={"source_prefix": "s3://bucket/"},
    original_table_name="callers"
)
# Result: "s3://bucket/callers"
```

**Features**:
- Layer-specific path construction (bronze from S3, silver from Delta)
- Explicit source_path override support
- Extensible to new layers

#### ConfigMerger
**Responsibility**: Merge configurations with proper precedence rules

```python
from pipeline_framework.config.config_merger import ConfigMerger

merger = ConfigMerger()

# Merge with defaults
config = merger.merge_with_defaults(layer_config, layer_defaults)

# Resolve primary keys with precedence: table > layer > defaults
primary_keys = merger.resolve_primary_keys(table_def, layer_config, layer_defaults)

# Merge transformer lists without duplicates
transformers = merger.merge_transformers(base_transformers, extended_transformers)
```

**Features**:
- Declarative configuration merging
- Clear precedence rules
- Transformer list deduplication
- Special handling for transformer-specific configs (e.g., PrivateAI)

### 2. Orchestration Layer

#### pipeline_entry.py
**Responsibility**: Entry point that orchestrates the pipeline flow

```python
from pipeline_framework.pipeline_entry import main

main(
    config_path="path/to/tables.yml",
    layer="bronze",
    env="dev",
    user_prefix="john.doe",
    spark=spark_session
)
```

**Flow**:
1. Load YAML configuration
2. Build table configurations for specified layer
3. Execute pipeline for each table via StreamingPipelineCoordinator

#### StreamingPipelineCoordinator
**Responsibility**: Coordinate the read-transform-load pipeline for a single table

**Flow**:
1. Initialize data reader (based on reader type)
2. Create transformer pipeline (chain transformers)
3. Initialize loader (merge/append strategy)
4. Execute: read → transform → load

### 3. Reader Layer (`reader/`)

Abstracts different data sources using factory pattern.

**Available Readers**:
- `kafka`: Read from Kafka topics
- `json`: Read from JSON files (S3/ADLS)
- `streaming_table`: Read from Delta streaming tables

### 4. Transformer Layer (`transformer/`)

Chains multiple transformations using pipeline pattern.

**Available Transformers**:
- `load_timestamp`: Add load timestamp
- `type_cast`: Cast column types
- `redaction`: Redact PII fields conditionally
- `decryption`: Decrypt encrypted columns
- `batch_privateai_scrubber`: Scrub PII using PrivateAI
- `trim_phone`: Normalize phone numbers
- `vrd_transformer`: Filter rows based on VRD lists

### 5. Loader Layer (`loader/`)

Handles data persistence using strategy pattern.

**Available Loaders**:
- `merge`: CDC-aware merge operations (requires primary_keys)
- `append`: Append-only operations

## Configuration Format

### Unified YAML Structure

```yaml
# Global configuration
privateai:
  privateai_url: "https://..."
  privateai_batch_size: 500

# Layer-specific defaults
layer_defaults:
  bronze:
    reader: json
    loader: merge
    source_prefix: s3://bucket/path/
    identity: [id]
    transformers:
      - load_timestamp
  
  silver:
    reader: streaming_table
    loader: merge
    source_catalog: ctl_${env}_bronze
    source_schema: schema_name
    identity: [id]
    read_change_feed: true
    transformers:
      - load_timestamp
      - batch_privateai_scrubber

# Table definitions
tables:
  - table: callers
    identity: [id]  # Override default identity
    sequence_by: updated_at
    bronze: {}  # Use defaults
    silver:
      transformers_extend:  # Add to defaults
        - type_cast
        - redaction
      type_cast:
        created_at: timestamp
        age: int
      redaction:
        - email: {"condition": null, "redaction_value": "[redacted]"}
```

### Configuration Precedence

For most fields:
1. **Table-level** (highest priority)
2. **Layer-specific** 
3. **Layer defaults** (lowest priority)

For identity/primary_keys:
1. `table_def["identity"]` - Table-level identity
2. `layer_config["identity"]` - Layer-specific identity
3. `layer_defaults["identity"]` - Default identity

## Adding New Data Sources

The modular design makes it easy to add new data sources:

### Option 1: Add New Reader

```python
# reader/readers/new_source_reader.py
from reader.base_reader import BaseReader

class NewSourceReader(BaseReader):
    def read(self):
        # Implement data reading logic
        return df
```

```python
# reader/reader_factory.py
def create_reader(config):
    if config.reader == "new_source":
        return NewSourceReader(config)
    # ... existing readers
```

### Option 2: Use Existing Readers

Most data sources can use existing readers:
- CSV/JSON files → `json` reader
- Kafka topics → `kafka` reader
- Delta tables → `streaming_table` reader

Simply add a new table definition to your `tables.yml`:

```yaml
tables:
  - table: new_data_source
    identity: [id]
    sequence_by: updated_at
    bronze:
      source_path: s3://bucket/new-source/
    silver: {}
```

## Testing Strategy

### Unit Tests

Each module has comprehensive unit tests:

- `tests/unit/config_loader_test.py` - ConfigLoader tests
- `tests/unit/table_name_resolver_test.py` - TableNameResolver tests
- `tests/unit/source_path_builder_test.py` - SourcePathBuilder tests
- `tests/unit/config_merger_test.py` - ConfigMerger tests
- `tests/unit/pipeline_entry_test.py` - Integration tests

### Running Tests

```bash
# Run all tests
python3 -m pytest tests/unit -v

# Run specific module tests
python3 -m pytest tests/unit/config_loader_test.py -v

# Run with coverage
python3 -m pytest tests/unit --cov=src/pipeline_framework --cov-report=term-missing
```

## Migration Guide

### For Existing Pipelines

**No changes required!** The refactoring maintains 100% backward compatibility. All existing configurations will continue to work without modification.

### For New Pipelines

Use the same YAML configuration format. The framework will automatically use the new modular components.

### For Direct API Usage

If you're calling functions directly (not common):

```python
# Old way (still works)
from pipeline_framework.pipeline_entry import build_table_config

# New way (recommended for new code)
from pipeline_framework.config.config_loader import ConfigLoader
from pipeline_framework.config.config_merger import ConfigMerger
# etc.
```

## Performance Considerations

The refactoring focuses on code organization and does not change execution performance:

- Configuration loading happens once at startup
- Runtime pipeline execution (read → transform → load) is unchanged
- No additional overhead from modular structure

## Future Enhancements

Based on the assessment document, potential future improvements include:

1. **Type Safety**: Migrate from dicts to typed dataclasses for configuration
2. **Validation**: Add JSON schema validation for configurations
3. **Plugin Architecture**: Support custom layers (Gold, Platinum) without modifying core code
4. **Configuration Hooks**: Allow custom processing hooks for special cases
5. **Enhanced Templating**: Support more complex variable substitution (Jinja2?)

See [Pipeline Framework Assessment](../pipeline-framework-assessment.md) for detailed proposals.

## Troubleshooting

### Import Errors

If you see import errors like `ModuleNotFoundError: No module named 'config'`:

1. Check that you're running from the correct directory
2. Ensure `sys.path` includes the pipeline_framework directory
3. Verify Python version is 3.12+ (as specified in pyproject.toml)

### Configuration Errors

Common configuration issues:

1. **Merge loader without primary_keys**: Merge operations require `identity` to be set
2. **Missing source_path**: Provide explicit `source_path` or ensure layer defaults are complete
3. **Environment variable not substituted**: Check that variable name matches (e.g., `${env}`)

### Test Failures

If tests fail after changes:

1. Run linter: `python3 -m ruff check .`
2. Run formatter: `python3 -m ruff format .`
3. Check for missing dependencies: `pip install -r requirements.txt`

## Contributing

When making changes to the pipeline framework:

1. **Follow the modular structure**: Each module should have a single responsibility
2. **Add tests**: New functionality requires corresponding unit tests
3. **Maintain backward compatibility**: Existing configurations must continue to work
4. **Document changes**: Update this README and add docstrings
5. **Run full test suite**: Ensure all tests pass before submitting PR

## Support

For questions or issues:

1. Check the [Assessment Document](../pipeline-framework-assessment.md) for architectural decisions
2. Review existing test cases for usage examples
3. Contact the data platform team

## References

- [Databricks Delta Live Tables](https://docs.databricks.com/delta-live-tables/index.html)
- [Medallion Architecture](https://www.databricks.com/glossary/medallion-architecture)
- [Pipeline Framework Assessment](../pipeline-framework-assessment.md)
