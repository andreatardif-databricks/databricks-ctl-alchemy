# DLT Framework - YAML-Driven Delta Live Tables Pipeline

## Overview

A YAML-driven framework for building Databricks Delta Live Tables (DLT) pipelines using a modular factory pattern. The framework provides a declarative approach to defining data ingestion pipelines with support for multiple data sources, transformations, and loading patterns.

## Architecture

The framework uses a modular factory pattern with four core components:

1. **Interpreter** - Parses YAML configuration and creates structured specification objects
2. **Reader** - Connects to data sources and reads data as Spark DataFrames
3. **Transformer** - Applies data transformations in sequence
4. **Loader** - Orchestrates the pipeline and persists data using DLT

### Entry Points

- **main.py** - Entry point that loads YAML config, splits tables, and orchestrates pipeline execution
- **framework.py** - Core `DLTFramework` class that coordinates all factories

## Folder Structure

```
dlt_framework/
├── main.py                          # Entry point - loads YAML and splits tables
├── framework.py                     # DLTFramework class - orchestrates pipeline
│
├── config/                          # Configuration and interpretation
│   ├── base_interpreter.py          # Abstract BaseInterpreter
│   ├── interpreter_factory.py       # create_interpreter(config)
│   ├── pipeline_config.py           # PipelineConfig dataclass
│   ├── interpreters/
│   │   └── default_interpreter.py   # DefaultInterpreter implementation
│   └── specs/
│       ├── kafka_spec.py            # KafkaSpec dataclass
│       └── json_spec.py             # JSONSpec dataclass
│
├── reader/                          # Data source readers
│   ├── base_reader.py               # Abstract BaseReader
│   ├── reader_factory.py            # create_reader(config)
│   └── readers/
│       ├── json_cloudfiles_reader.py       # JSON CloudFiles/Auto Loader
│       └── streaming_table_reader.py       # DLT streaming table reader
│
├── transformer/                     # Data transformations
│   ├── base_transformer.py          # Abstract BaseTransformer
│   ├── transformer_factory.py       # create_transformers(list, config)
│   ├── transformerrunner.py         # TransformerRunner for chaining
│   └── transformers/
│       └── time_append_transformer.py      # Adds dbx_load_ts timestamp
│
├── loader/                          # Data persistence
│   ├── base_loader.py               # Abstract BaseLoader
│   ├── loader_factory.py            # create_loader(config)
│   ├── loaderutil.py                # DLTLoader utility class
│   └── loaders/
│       ├── append_loader.py         # Append-only loader
│       └── merge_loader.py          # CDC/merge loader
│
└── yaml/                            # Example configurations
    └── chimera/
        ├── bronze.yml               # Bronze layer example
        └── silver.yml               # Silver layer example
```

## YAML Configuration

### Basic Structure

```yaml
pipeline:
  catalog: my_catalog
  schema: my_schema
  
  # Table template with common settings
  table_template: &table_template
    interpreter: default
    reader: json
    transformers: [time_append]
    loader: append
  
  tables:
    - table: my_table
      source_path: s3://bucket/path
      <<: *table_template
```

### Bronze Layer Example

```yaml
pipeline:
  catalog: ctl_dev_bronze
  schema: chimeradb
  
  table_template: &table_template
    reader: json
    loader: append
    interpreter: default
  
  tables:
    - table: callers
      source_path: s3://redpanda-ingest-raw/public/callers
      <<: *table_template
```

### Silver Layer Example (with CDC)

```yaml
pipeline:
  catalog: ctl_dev_silver
  schema: chimeradb
  
  table_template: &table_template
    interpreter: default
    reader: streaming_table
    transformers: [time_append]
    loader: merge
    
  tables:
    - table: callers
      source_path: ctl_dev_bronze.chimeradb.callers
      primary_keys: [id]
      sequence_by: [enqueue_time]
      <<: *table_template
```

### Configuration Fields

#### Pipeline Level

- **catalog** - Target catalog name
- **schema** - Target schema name
- **table_template** - YAML anchor for common table settings

#### Table Level

- **table** - Table name
- **source_path** - Source location (S3 path or table name)
- **reader** - Reader type (`json`, `streaming_table`)
- **loader** - Loader type (`append`, `merge`, `dlt_merge`, `cdc`)
- **interpreter** - Interpreter type (default: `default`)
- **transformers** - List of transformer names (e.g., `[time_append]`)
- **primary_keys** - Primary key columns for CDC/merge loaders
- **sequence_by** - Columns for ordering changes in CDC operations
- **table_properties** - Additional DLT table properties
- **table_schema** - Explicit schema (optional, otherwise inferred)
- **otherproperties** - Source-specific configuration (Kafka, JSON options)

## Core Components

### 1. Interpreter

**Purpose**: Parse YAML configuration and create structured `PipelineConfig` objects with source-specific specs.

**Factory**: 
```python
create_interpreter(config) -> BaseInterpreter
```

**Implementations**:
- `DefaultInterpreter` - Standard interpreter that creates `PipelineConfig` from YAML

**PipelineConfig Dataclass**: Contains all structured configuration:
- Table metadata (catalog, schema, table name)
- Reader/loader configuration
- Source specs (`kafka_spec`, `json_spec`)
- CDC configuration (primary_keys, sequence_by)
- Spark session reference

**Spec Classes**:
- `KafkaSpec` - Kafka connection settings (bootstrap servers, topic, security)
- `JSONSpec` - JSON reader options for Auto Loader

---

### 2. Reader

**Purpose**: Connect to data sources and return Spark DataFrames.

**Factory**: 
```python
create_reader(config: PipelineConfig) -> BaseReader
```

**Implementations**:

#### JSONCloudFilesReader
Reads JSON from cloud storage using Auto Loader (cloudFiles format)
- Supports schema inference and evolution
- Reads from `source_path` (S3/cloud storage)
- Uses `json_spec.options` for additional configuration

#### StreamingTableReader
Reads from DLT streaming tables
- Uses `source_path` as table name (catalog.schema.table)
- Returns streaming DataFrame

**Abstract Method**: 
```python
read() -> DataFrame
```

---

### 3. Transformer

**Purpose**: Apply data transformations to DataFrames.

**Factory**: 
```python
create_transformers(transformer_list: List[str], config: PipelineConfig) -> BaseTransformer | None
```

**Returns**:
- Single transformer if list has one item
- `TransformerRunner` if multiple transformers (chains them)
- `None` if list is empty

**Implementations**:
- `TimeAppendTransformer` - Adds `dbx_load_ts` column with current timestamp

**TransformerRunner**: Executes multiple transformers in sequence

**Abstract Method**: 
```python
_transform(df: DataFrame) -> DataFrame
```

**Public Method**: 
```python
transform() -> Callable[[DataFrame], DataFrame]
```

---

### 4. Loader

**Purpose**: Orchestrate pipeline execution and persist data using DLT.

**Factory**: 
```python
create_loader(config: PipelineConfig) -> BaseLoader
```

**Implementations**:

#### AppendLoader
Creates streaming table with append flow
- Uses `DLTLoader.create_streaming_table()`
- Uses `DLTLoader.create_append()`

#### MergeLoader
Creates streaming table with CDC flow for merge/upsert
- Creates streaming table
- Creates view with reader + transformers
- Applies CDC flow with `create_auto_cdc_flow()`

**DLTLoader Utility Class**:
- `create_streaming_table()` - Creates DLT streaming table
- `create_append()` - Creates append flow decorator
- `create_auto_cdc_flow()` - Creates CDC flow for merge operations
- `create_view()` - Creates DLT view for intermediate processing

**Abstract Method**: 
```python
load(reader: BaseReader, transformer: BaseTransformer)
```

## Execution Flow

```
┌─────────────────────────────────────────────────────────────┐
│                    YAML-Driven DLT Pipeline                 │
└─────────────────────────────────────────────────────────────┘
                             │
                             ▼
┌─────────────────────────────────────────────────────────────┐
│  main.py                                                    │
│  • load_yaml_config(config_path)                            │
│  • split_tables(config) → separate pipeline per table      │
│  • For each table_config:                                   │
│    └─ DLTFramework(table_config, spark).run()              │
└─────────────────────────────────────────────────────────────┘
                             │
                             ▼
┌─────────────────────────────────────────────────────────────┐
│  framework.py: DLTFramework.run()                           │
│                                                             │
│  Step 1: Interpret Configuration                            │
│    interpreter = create_interpreter(config)                 │
│    config = interpreter.interpret(config, spark)            │
│    → Returns PipelineConfig with structured specs          │
│                                                             │
│  Step 2: Create Reader                                      │
│    reader = create_reader(config)                           │
│    → Returns JSONCloudFilesReader | StreamingTableReader   │
│                                                             │
│  Step 3: Create Transformers (optional)                     │
│    if config.transformers:                                  │
│      transformer = create_transformers(transformers, config)│
│      → Returns TimeAppendTransformer | TransformerRunner   │
│                                                             │
│  Step 4: Create Loader and Execute                          │
│    loader = create_loader(config)                           │
│    loader.load(reader, transformer)                         │
│    → Creates DLT streaming table and flow                   │
└─────────────────────────────────────────────────────────────┘
                             │
                             ▼
┌─────────────────────────────────────────────────────────────┐
│  Loader Execution (DLT)                                     │
│                                                             │
│  AppendLoader:                                              │
│    1. Create streaming table                                │
│    2. Create append flow:                                   │
│       @dlt.append_flow                                      │
│       def append_flow():                                    │
│         df = reader.read()                                  │
│         if transformer:                                     │
│           df = transformer.transform()(df)                  │
│         return df                                           │
│                                                             │
│  MergeLoader:                                               │
│    1. Create streaming table                                │
│    2. Create view:                                          │
│       @dlt.view                                             │
│       def view():                                           │
│         df = reader.read()                                  │
│         if transformer:                                     │
│           df = transformer.transform()(df)                  │
│         return df                                           │
│    3. Apply CDC flow:                                       │
│       dlt.create_auto_cdc_flow(                             │
│         source=view,                                        │
│         target=table,                                       │
│         keys=primary_keys,                                  │
│         sequence_by=sequence_by                             │
│       )                                                     │
└─────────────────────────────────────────────────────────────┘
```

## Usage

### 1. Define YAML Configuration

Create a YAML file (e.g., `pipeline.yml`) with your pipeline definition:

```yaml
pipeline:
  catalog: my_catalog
  schema: my_schema
  tables:
    - table: my_table
      source_path: s3://bucket/path
      reader: json
      loader: append
```

### 2. Configure Databricks Asset Bundle (DAB)

In your DAB configuration, reference the framework:

```yaml
resources:
  pipelines:
    my_pipeline:
      name: my_pipeline
      libraries:
        - notebook:
            path: src/dlt_framework/main.py
      configuration:
        config_path: yaml/my_pipeline.yml
```

### 3. Deploy and Run

```bash
databricks bundle deploy
databricks bundle run my_pipeline
```

The framework will:
1. Load the YAML configuration
2. Split tables into separate pipeline contexts
3. For each table, create interpreter → reader → transformer → loader
4. Execute the DLT pipeline

## Extending the Framework

### Adding a New Reader

1. Create a class in `reader/readers/` that inherits from `BaseReader`
2. Implement `read() -> DataFrame`
3. Add mapping to `reader_factory.py`

**Example:**

```python
from reader.base_reader import BaseReader
from config.pipeline_config import PipelineConfig
from pyspark.sql import DataFrame

class MyReader(BaseReader):
    def __init__(self, config: PipelineConfig):
        self.config = config
    
    def read(self) -> DataFrame:
        # Your implementation
        return df
```

### Adding a New Transformer

1. Create a class in `transformer/transformers/` that inherits from `BaseTransformer`
2. Implement `_transform(df: DataFrame) -> DataFrame`
3. Add mapping to `transformer_factory.py`

**Example:**

```python
from transformer.base_transformer import BaseTransformer
from pyspark.sql import DataFrame

class MyTransformer(BaseTransformer):
    def __init__(self, config: PipelineConfig):
        self.config = config
    
    def _transform(self, df: DataFrame) -> DataFrame:
        # Your transformation logic
        return df
```

### Adding a New Loader

1. Create a class in `loader/loaders/` that inherits from `BaseLoader`
2. Implement `load(reader, transformer)`
3. Add mapping to `loader_factory.py`

**Example:**

```python
from loader.base_loader import BaseLoader
from config.pipeline_config import PipelineConfig

class MyLoader(BaseLoader):
    def __init__(self, config: PipelineConfig):
        self.config = config
    
    def load(self, reader: BaseReader, transformer: BaseTransformer):
        # Your loading logic using DLTLoader utilities
        pass
```

## Design Principles

1. **YAML as Single Source of Truth** - All pipeline configuration in YAML
2. **Factory Pattern** - Extensible component creation through factories
3. **Separation of Concerns** - Each component has a single responsibility
4. **Spec Objects** - Type-safe configuration through dataclasses
5. **DLT Native** - Uses Databricks Delta Live Tables decorators and APIs
6. **Streaming First** - Designed for streaming data pipelines

## Key Features

- ✅ **Declarative Configuration** - Define pipelines in YAML without code
- ✅ **Modular Design** - Plug-and-play components via factory pattern
- ✅ **Multi-Table Support** - Process multiple tables from single YAML
- ✅ **CDC Support** - Built-in change data capture with merge loader
- ✅ **Auto Loader** - CloudFiles integration for efficient cloud ingestion
- ✅ **Schema Evolution** - Automatic schema inference and evolution
- ✅ **Transformation Chaining** - Apply multiple transformations in sequence
- ✅ **Type Safety** - Structured configuration with dataclasses