# DLT Framework - YAML-Driven Delta Live Tables Pipeline

> **Recent Update (2026-02-06)**: The framework has been refactored to improve modularity and maintainability. See the [Architecture Guide](../../docs/pipeline-framework-architecture.md) for details on the new modular structure and the [Assessment Document](../../docs/pipeline-framework-assessment.md) for the rationale behind the changes.

## Overview

A YAML-driven framework for building Databricks Delta Live Tables (DLT) pipelines using a modular factory pattern. The framework provides a declarative approach to defining data ingestion pipelines with support for multiple data sources, transformations, and loading patterns.

---

## Understanding the Factory Pattern: Why This Framework Exists

### The Evolution: From Monolithic to Modular

Wakanda ETL system served us well, handling complex transformations with proven strategies for PII scrubbing, encryption, and data quality. As our data landscape grew, we learned valuable lessons about what works at scale.

Consider the challenge of adding a new data source to a monolithic pipeline. You'd typically open a consolidated Python file with multiple concerns:

```python
def process_table(table_name):
    # Reading logic for different sources mixed together
    if source_type == "S3":
        df = spark.read.parquet(s3_path)  # 20 lines of S3 logic
    elif source_type == "JDBC":
        df = spark.read.jdbc(jdbc_url, table)  # 30 lines of JDBC logic
    elif source_type == "StreamingTable":
        df = spark.readStream.table(...)  # Your new 50 lines here
    
    # Transformations mixed in
    df = df.transform(decrypt).transform(scrub).transform(cast)
    
    # Writing logic
    if load_type == "append":
        df.write.mode("append").saveAsTable(target)
    elif load_type == "merge":
        # 50 lines of manual merge logic
    
    # Monitoring, error handling, etc...
```

**The Growth Challenge:** As our pipeline ecosystem expanded, we noticed patterns:
- New data sources required understanding the full codebase context
- Changes in one area required regression testing across all integrations
- Team members needed significant ramp-up time to contribute
- Parallel development on the same files created merge conflicts

These aren't failures—they're natural consequences of a successful system growing beyond its original scope.

---

### The Evolution: Factory Pattern

The **Factory Pattern** builds on our learnings by introducing **specialized components** that do one thing well, with **factories** that assemble them as needed.

Think of it like evolving from **craft workshop to assembly line**:
- **Previous approach:** Skilled craftspeople who understand the entire build process. Deep knowledge, but limited parallelization. Apprentices need years to learn everything.
- **Factory Pattern approach:** Specialized assembly stations (Engine Assembly, Paint Booth, Electronics Lab). Each station has focused expertise and can work independently. New team members can contribute to one station quickly. Want to add a sunroof station? The existing stations continue unchanged.

This isn't about replacing expertise—it's about **organizing it differently** to scale with our growing needs.

#### How It Works in Practice

**Step 1:** Someone defines what they want built in YAML (a build specification, not assembly instructions!)

```yaml
tables:
  - table: events
    source_path: /data/events
    reader: json         # ← Specify the data source type
    loader: append       # ← Specify how to load it
```

**Step 2:** The assembly line coordinator (Factory) reads this specification:
> "They need a 'json' reader? Let me route this to the JSON assembly station."

**Step 3:** The Factory looks up and activates the right station:

```python
# In reader_factory.py - the assembly line coordinator
def create_reader(config):
    reader_map = {
        'json': JSONCloudFilesReader,      # JSON Assembly Station
        'streaming_table': StreamingTableReader,  # Streaming Station ← Activated!
    }
    return reader_map[config.reader](config)  # Returns the specialized station
```

**Step 4:** Each assembly station does its specialized job:

```python
# In streaming_table_reader.py - the Streaming Table Assembly Station (just 20 focused lines)
class StreamingTableReader(BaseReader):
    def read(self):
        return spark.readStream.table(...)
```

---

### Architectural Comparison: Consolidated vs Modular

As our data sources grew from 3 to 10+ integrations, the architectural differences became clear:

**Consolidated Architecture:**
```
platformdb_full_load.py (800 lines)
├── Lines 150-200: S3 logic
├── Lines 201-250: JDBC logic
├── Lines 251-290: Azure logic
└── All concerns in one place
```

**Strengths:** Complete context in one file, proven transformation strategies  
**Challenge at scale:** Changes require understanding the full codebase

**Modular Architecture:**
```
reader/readers/
├── s3_autoloader_reader.py (25 lines)
├── jdbc_reader.py (30 lines)
├── azure_blob_reader.py (28 lines)
└── snowflake_reader.py (35 lines)
```

**Strengths:** Independent development, focused components  
**Trade-off:** Requires understanding the factory pattern

---

### Adding Your First Component

Here's how the modular pattern works in practice:

**Task:** Add a transformer that masks email addresses

**In the Modular Framework:**

**Step 1:** Create one focused file (30 lines)
```python
# transformer/transformers/email_mask_transformer.py
class EmailMaskTransformer(BaseTransformer):
    def _transform(self, df):
        return df.withColumn("email", 
            F.regexp_replace("email", "@.*", "@***"))
```

**Step 2:** Register it in the factory (1 line)
```python
# transformer_factory.py
transformer_map = {
    'time_append': TimeAppendTransformer,
    'email_mask': EmailMaskTransformer,  # ← Add this
}
```

**Step 3:** Use it in YAML (1 line)
```yaml
transformers: [email_mask, time_append]
```

**Done!** 30 minutes, zero risk, fully tested, ready for production.

---

### Key Takeaway

The Factory Pattern from one giant file to small, focused components that are easy to:
- **Understand** (read 30 lines, not 800)
- **Test** (test one thing, not everything)
- **Change** (modify in isolation, no ripple effects)
- **Remove** (delete a file, not untangle spaghetti)

---

## Architecture

The framework uses a modular factory pattern with four core components:

1. **Interpreter** - Parses YAML configuration and creates structured specification objects
2. **Reader** - Connects to data sources and reads data as Spark DataFrames
3. **Transformer** - Applies data transformations in sequence
4. **Loader** - Orchestrates the pipeline and persists data using DLT

### Parallelization Model

**Framework Registration:** The framework loops through tables sequentially, registering each table's DLT definitions (views, streaming tables, CDC flows).

**DLT Execution:** Once all tables are registered, DLT's execution engine automatically:
- Analyzes dependencies between tables to build a DAG (Directed Acyclic Graph)
- Executes independent tables in parallel
- Respects dependencies (e.g., Silver tables wait for Bronze tables to complete)
- Optimizes cluster resources across parallel operations

**Example:**
```yaml
tables:
  - table: events_bronze      # No dependencies
  - table: users_bronze       # No dependencies  
  - table: events_silver      # Depends on events_bronze
  - table: users_silver       # Depends on users_bronze
```

**Execution Pattern:**
- `events_bronze` and `users_bronze` run **in parallel** (no dependencies)
- `events_silver` and `users_silver` run **in parallel after** their Bronze dependencies complete

This means you get the best of both worlds: simple sequential framework code for registration, with automatic parallel execution at runtime.

### Entry Points

- **pipeline_entry.py** - Entry point that loads YAML config, creates table configs, and orchestrates pipeline execution
- **pipeline_coordinator.py** - Core `StreamingPipelineCoordinator` class that coordinates all factories

## Folder Structure

```
pipeline_framework/
├── pipeline_entry.py                # Entry point - loads YAML and creates table configs
├── pipeline_coordinator.py          # StreamingPipelineCoordinator - orchestrates pipeline
│
├── config/                          # Configuration and building
│   ├── base_interpreter.py          # Abstract BaseConfigBuilder
│   ├── interpreter_factory.py       # create_config_builder(config)
│   ├── pipeline_config.py           # PipelineConfig dataclass
│   ├── interpreters/
│   │   └── default_interpreter.py   # YAMLConfigBuilder implementation
│   └── specs/
│       └── json_spec.py             # JSONSpec dataclass
│
├── reader/                          # Data source readers
│   ├── base_reader.py               # Abstract BaseReader
│   ├── reader_factory.py            # create_reader(config)
│   └── readers/
│       ├── json_cloudfiles_reader.py       # JSON CloudFiles/Auto Loader
│       └── streaming_table_reader.py       # Streaming table reader
│
├── transformer/                     # Data transformations
│   ├── base_transformer.py          # Abstract BaseTransformer
│   ├── transformer_factory.py       # create_transformer_pipeline(list, config)
│   ├── transformer_pipeline.py      # TransformerPipeline for chaining
│   └── transformers/
│       └── time_append_transformer.py      # Adds dbx_load_ts timestamp
│
├── loader/                          # Pipeline definition builders
│   ├── base_loader.py               # Abstract BasePipelineLoader
│   ├── loader_factory.py            # create_pipeline_loader(config)
│   ├── streaming_table_builder.py   # StreamingTableBuilder utility class
│   └── loaders/
│       ├── append_loader.py         # Append-only pipeline loader
│       └── merge_loader.py          # CDC/merge pipeline loader
│
└── yaml/                            # Example configurations
    └── chimera/
        ├── bronze.yml               # Bronze layer configuration
        └── silver.yml               # Silver layer configuration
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
- **otherproperties** - Source-specific configuration (JSON options, etc.)

## Core Components

### 1. Config Builder

**Purpose**: Build YAML configuration into structured `PipelineConfig` objects with source-specific specs.

**Factory**: 
```python
create_config_builder(config) -> BaseConfigBuilder
```

**Implementations**:
- `YAMLConfigBuilder` - Standard config builder that creates `PipelineConfig` from YAML

**PipelineConfig Dataclass**: Contains all structured configuration:
- Table metadata (catalog, schema, table name)
- Reader/loader configuration
- Source specs (`json_spec`)
- CDC configuration (primary_keys, sequence_by)
- Spark session reference

**Spec Classes**:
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
create_transformer_pipeline(transformer_list: List[str], config: PipelineConfig) -> BaseTransformer | None
```

**Returns**:
- Single transformer if list has one item
- `TransformerPipeline` if multiple transformers (chains them)
- `None` if list is empty

**Implementations**:
- `TimeAppendTransformer` - Adds `dbx_load_ts` column with current timestamp

**TransformerPipeline**: Executes multiple transformers in sequence

**Abstract Method**: 
```python
_transform(df: DataFrame) -> DataFrame
```

**Public Method**: 
```python
transform() -> Callable[[DataFrame], DataFrame]
```

---

### 4. Pipeline Loader

**Purpose**: Build and register streaming pipeline definitions.

**Factory**: 
```python
create_pipeline_loader(config: PipelineConfig) -> BasePipelineLoader
```

**Implementations**:

#### AppendPipelineLoader
Builds streaming table with append flow
- Uses `StreamingTableBuilder.register_streaming_table()`
- Uses `StreamingTableBuilder.build_append_flow()`

#### MergePipelineLoader
Builds streaming table with CDC flow for merge/upsert
- Registers streaming table
- Registers view with reader + transformers
- Registers CDC flow with `register_cdc_flow()`

**StreamingTableBuilder Utility Class**:
- `register_streaming_table()` - Registers streaming table definition
- `build_append_flow()` - Builds append flow decorator
- `register_cdc_flow()` - Registers CDC flow for merge operations
- `register_view()` - Registers view for intermediate processing

**Abstract Method**: 
```python
build_and_register(reader: BaseReader, transformer: BaseTransformer)
```

## Execution Flow

```
┌─────────────────────────────────────────────────────────────┐
│              YAML-Driven Streaming Pipeline                 │
└─────────────────────────────────────────────────────────────┘
                             │
                             ▼
┌─────────────────────────────────────────────────────────────┐
│  pipeline_entry.py                                          │
│  • load_yaml_config(config_path)                            │
│  • create_table_configs(config) → separate pipeline config  │
│  • For each table_config:                                   │
│    └─ StreamingPipelineCoordinator(table_config, spark).run()│
└─────────────────────────────────────────────────────────────┘
                             │
                             ▼
┌─────────────────────────────────────────────────────────────┐
│  pipeline_coordinator.py: StreamingPipelineCoordinator.run()│
│                                                             │
│  Step 1: Build Configuration                                │
│    config_builder = create_config_builder(config)           │
│    config = config_builder.build_config(config, spark)      │
│    → Returns PipelineConfig with structured specs          │
│                                                             │
│  Step 2: Create Reader                                      │
│    reader = create_reader(config)                           │
│    → Returns JSONCloudFilesReader | StreamingTableReader   │
│                                                             │
│  Step 3: Create Transformer Pipeline (optional)             │
│    if config.transformers:                                  │
│      transformer = create_transformer_pipeline(transformers, config)│
│      → Returns TimeAppendTransformer | TransformerPipeline │
│                                                             │
│  Step 4: Create Pipeline Loader and Execute                 │
│    loader = create_pipeline_loader(config)                  │
│    loader.build_and_register(reader, transformer)           │
│    → Registers streaming table and flow definitions         │
└─────────────────────────────────────────────────────────────┘
                             │
                             ▼
┌─────────────────────────────────────────────────────────────┐
│  Pipeline Loader Execution                                  │
│                                                             │
│  AppendPipelineLoader:                                      │
│    1. Register streaming table                              │
│    2. Build append flow:                                    │
│       @dp.append_flow                                       │
│       def append_flow():                                    │
│         df = reader.read()                                  │
│         if transformer:                                     │
│           df = transformer.transform()(df)                  │
│         return df                                           │
│                                                             │
│  MergePipelineLoader:                                       │
│    1. Register streaming table                              │
│    2. Register view:                                        │
│       @dp.view                                              │
│       def view():                                           │
│         df = reader.read()                                  │
│         if transformer:                                     │
│           df = transformer.transform()(df)                  │
│         return df                                           │
│    3. Register CDC flow:                                    │
│       dp.create_auto_cdc_flow(                              │
│         source=view,                                        │
│         target=table,                                       │
│         keys=primary_keys,                                  │
│         sequence_by=sequence_by                             │
│       )                                                     │
└─────────────────────────────────────────────────────────────┘
```

## Pipeline Architectures

### 1. Raw to Bronze (Ingestion)

The Bronze layer typically handles raw data ingestion. It reads files from cloud storage (S3) using Auto Loader and appends them to a Delta table.

**Configuration Pattern:**
- **Reader:** `json` (uses Auto Loader)
- **Loader:** `append`
- **Goal:** Low-latency, append-only ingestion of raw data.

```mermaid
graph LR
    subgraph Source
        S3["S3 Bucket<br/>JSON Files"]
    end

    subgraph Pipeline_Framework
        Reader["JSON Reader<br/>(Auto Loader)"]
        Loader["Append Loader"]
    end

    subgraph Destination
        Bronze["Bronze Table<br/>(Streaming)"]
    end

    S3 -->|Stream| Reader
    Reader -->|DataFrame| Loader
    Loader -->|Append| Bronze
```

### 2. Bronze to Silver (CDC & Refinement)

The Silver layer handles data cleaning, deduplication, and applying Change Data Capture (CDC) to ensure the table reflects the latest state.

**Configuration Pattern:**
- **Reader:** `streaming_table` (reads from Bronze)
- **Loader:** `merge` (handles UPSERTs)
- **Keys:** `primary_keys` and `sequence_by` required for CDC.

```mermaid
graph LR
    subgraph Source
        Bronze["Bronze Table"]
    end

    subgraph Pipeline_Framework
        Reader["Streaming Table Reader"]
        Transformer["Transformers<br/>(Clean/Timestamp)"]
        Loader["Merge Loader"]
    end

    subgraph DLT_Internal
        View["Internal View"]
        CDC["CDC Flow<br/>(apply_changes)"]
    end

    subgraph Destination
        Silver["Silver Table"]
    end

    Bronze -->|Stream| Reader
    Reader -->|DataFrame| Transformer
    Transformer -->|DataFrame| Loader
    Loader -->|Create| View
    View -->|Source| CDC
    CDC -->|Merge/Upsert| Silver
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
            path: src/pipeline_framework/pipeline_entry.py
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

### Adding a New Pipeline Loader

1. Create a class in `loader/loaders/` that inherits from `BasePipelineLoader`
2. Implement `build_and_register(reader, transformer)`
3. Add mapping to `loader_factory.py`

**Example:**

```python
from loader.base_loader import BasePipelineLoader
from config.pipeline_config import PipelineConfig

class MyPipelineLoader(BasePipelineLoader):
    def __init__(self, config: PipelineConfig):
        self.config = config
    
    def build_and_register(self, reader: BaseReader, transformer: BaseTransformer):
        # Your loading logic using StreamingTableBuilder utilities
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

---

## End-to-End Architecture Flow

This section traces how data flows through the framework from source to destination, using a complete example: reading JSON files from S3 (Bronze layer) and writing to a Silver table with CDC merge operations.

### Use Case: S3 → Bronze → Silver

**Scenario:**
1. **Bronze Layer**: Read JSON files from S3 bucket, append to Bronze table
2. **Silver Layer**: Read from Bronze table, transform, merge/upsert to Silver table with CDC

### High-Level Data Flow

```
┌─────────────────────────────────────────────────────────────────┐
│                         ENTRY POINT                             │
│                    pipeline_entry.py                            │
│  1. Load YAML config                                            │
│  2. Split into individual table configs                         │
│  3. Create StreamingPipelineCoordinator per table               │
└─────────────────────────────────────────────────────────────────┘
                            │
                            ▼
┌─────────────────────────────────────────────────────────────────┐
│                      ORCHESTRATION                              │
│                 pipeline_coordinator.py                         │
│                StreamingPipelineCoordinator                     │
│  1. Build config   (config module)                              │
│  2. Create reader  (reader module)                              │
│  3. Create transformers (transformer module)                    │
│  4. Create loader  (loader module)                              │
│  5. Execute: loader.build_and_register(reader, transformer)     │
└─────────────────────────────────────────────────────────────────┘
                            │
         ┌──────────────────┼──────────────────┐
         │                  │                  │
         ▼                  ▼                  ▼
┌────────────────┐  ┌────────────────┐  ┌────────────────┐
│  CONFIG        │  │  READER        │  │  TRANSFORMER   │
│  Parse YAML    │  │  Read data     │  │  Transform     │
│  Build specs   │  │  Return DF     │  │  Add columns   │
└────────────────┘  └────────────────┘  └────────────────┘
                            │
                            ▼
                   ┌────────────────┐
                   │  LOADER        │
                   │  Register      │
                   │  tables/flows  │
                   └────────────────┘
```

---

### Bronze Layer Flow: S3 → Bronze Table

#### Step 1: YAML Configuration

The pipeline begins with a YAML file that serves as the declarative blueprint:

**Location:** `src/pipeline_framework/pipelines/chimera/bronze.yml`

```yaml
pipeline:
  # catalog: ctl_dev_bronze  # Injected by Databricks Asset Bundle
  # schema: chimeradb        # Based on target environment
  
  table_template: &table_template
    reader: json
    loader: append
  
  tables:
    - table: callers
      source_path: s3://redpanda-ingest-raw/public/callers
      <<: *table_template
```

**Key Points:**
- YAML anchors (`&table_template`, `<<: *table_template`) enable config reuse
- `catalog` and `schema` are injected by Databricks Asset Bundle based on environment
- Each table inherits common settings, reducing duplication

#### Step 2: Entry Point Bootstrap

**File:** `pipeline_entry.py`

The entry point loads configuration and creates isolated execution contexts:

```python
# 1. Load YAML config
config = load_yaml_config(config_path)

# 2. Split into individual table configs
table_configs = create_table_configs(config)
# Each table gets: {table, source_path, reader, loader, catalog, schema}

# 3. Execute each table's pipeline
for table_config in table_configs:
    coordinator = StreamingPipelineCoordinator(config=table_config, spark=spark)
    coordinator.run()  # ← Pipeline execution starts here
```

**Why split tables?** Each table gets independent processing—failures are isolated, and DLT can parallelize execution.

#### Step 3: Orchestration

**File:** `pipeline_coordinator.py`

The coordinator orchestrates factory calls in sequence:

```python
class StreamingPipelineCoordinator:
    def run(self):
        # Build configuration
        config = PipelineConfig.from_dict(self.config, spark=self.spark)
        # Result: catalog='ctl_dev_bronze', schema='chimeradb', 
        #         table='callers', reader='json', loader='append'
        
        # Create reader
        reader = create_reader(config)  # → JSONCloudFilesReader
        
        # Create transformer (none for Bronze)
        transformer = create_transformer_pipeline(config.transformers, config)  # → None
        
        # Create loader and execute
        loader = create_pipeline_loader(config)  # → AppendLoader
        loader.build_and_register(reader, transformer)
```

#### Step 4: Configuration Parsing

**File:** `config/pipeline_config.py`

Raw YAML dictionaries become strongly-typed Python objects:

```python
@dataclass
class PipelineConfig:
    table: str
    catalog: str
    schema: str
    reader: str
    loader: str
    source_path: str
    json_spec: Optional[JSONSpec] = None
    # ... other fields
    
    @classmethod
    def from_dict(cls, config: dict, spark=None) -> 'PipelineConfig':
        # Extract reader type and create source-specific specs
        reader = config.get('reader', '')
        
        if reader == 'json':
            json_spec = JSONSpec(options=config.get('otherproperties', {}).get('json', {}).get('options', {}))
        
        return cls(
            table=config['table'],
            catalog=config.get('catalog', ''),
            schema=config.get('schema', ''),
            reader=reader,
            loader=config.get('loader', 'append'),
            source_path=config.get('source_path', ''),
            json_spec=json_spec,
            spark=spark
        )
```

#### Step 5: Reader Creation

**File:** `reader/readers/json_cloudfiles_reader.py`

The reader configures Databricks Auto Loader for efficient S3 ingestion:

```python
class JSONCloudFilesReader(BaseReader):
    def read(self) -> DataFrame:
        spark = self.config.spark
        
        # Configure Auto Loader (cloudFiles format)
        df = (spark.readStream
              .format("cloudFiles")
              .option("cloudFiles.format", "json")
              .option("cloudFiles.schemaLocation", "/tmp/schemas")
              .load(self.config.source_path))  # s3://redpanda-ingest-raw/public/callers
        
        return df  # Streaming DataFrame (not yet executed)
```

**Key capabilities:**
- Automatic schema inference and evolution
- Efficient file tracking (processes new files only)
- Returns streaming DataFrame (continuous processing)

#### Step 6: Loader Registration

**File:** `loader/loaders/append_loader.py`

The loader registers DLT pipeline definitions (doesn't move data yet):

```python
class AppendLoader(BaseLoader):
    def build_and_register(self, reader, transformer):
        # 1. Register streaming table definition
        StreamingTableBuilder.register_streaming_table(self.config)
        
        # 2. Build append flow
        StreamingTableBuilder.build_append_flow(self.config, reader, transformer)
```

**File:** `loader/streaming_table_builder.py`

```python
class StreamingTableBuilder:
    @classmethod
    def register_streaming_table(cls, config: PipelineConfig):
        # Construct fully qualified table name
        name = f"{config.catalog}.{config.schema}.{config.table}"
        # Result: "ctl_dev_bronze.chimeradb.callers"
        
        # Register with DLT (doesn't create table yet)
        dp.create_streaming_table(name=name, table_properties=config.table_properties)
    
    @classmethod
    def build_append_flow(cls, config: PipelineConfig, reader, transformer):
        target = f"{config.catalog}.{config.schema}.{config.table}"
        
        # Define flow that DLT will execute
        @dp.append_flow(target=target)
        def append_flow():
            df = reader.read()  # Read from S3 via Auto Loader
            if transformer:
                df = transformer.transform()(df)
            return df  # DLT appends this to target table
```

#### Bronze Layer Summary

**What was registered:**
1. Streaming table: `ctl_dev_bronze.chimeradb.callers`
2. Append flow: S3 → Auto Loader → Bronze table (continuous append)

**Execution model:**
- Framework registers definitions with DLT
- DLT analyzes dependencies and creates execution plan
- When pipeline runs: Auto Loader monitors S3, processes new files, appends to Bronze table
- Exactly-once semantics via checkpointing

---

### Silver Layer Flow: Bronze → Silver Table (CDC)

The Silver layer demonstrates more sophisticated patterns: reading from streaming tables, applying transformations, and using CDC for intelligent merges.

#### Step 1: YAML Configuration

**Location:** `src/pipeline_framework/pipelines/chimera/silver.yml`

```yaml
pipeline:
  # catalog: ctl_dev_silver  # Environment-specific
  # schema: chimeradb
  
  table_template: &table_template
    reader: streaming_table  # Read from Bronze table
    transformers: [time_append]  # Add audit timestamp
    loader: merge  # CDC merge (not append)
    
  tables:
    - table: callers
      source_path: ctl_dev_bronze.chimeradb.callers  # Bronze table
      primary_keys: [id]  # For deduplication
      sequence_by: [enqueue_time]  # For ordering changes
      <<: *table_template
```

**Key differences from Bronze:**
- `reader: streaming_table` - reads from existing DLT table (not S3)
- `transformers: [time_append]` - adds `dbx_load_ts` audit column
- `loader: merge` - uses CDC for intelligent UPSERT (not append-only)
- `primary_keys` and `sequence_by` - required for CDC logic

#### Step 2-4: Entry Point → Coordinator → Config

Same flow as Bronze, but with different configuration values:

```python
# Resulting PipelineConfig:
config = PipelineConfig(
    catalog='ctl_dev_silver',
    schema='chimeradb',
    table='callers',
    reader='streaming_table',  # Different reader type
    loader='merge',  # Different loader type
    source_path='ctl_dev_bronze.chimeradb.callers',
    transformers=['time_append'],  # Transformations enabled
    primary_keys=['id'],
    sequence_by=['enqueue_time']
)
```

#### Step 5: Reader Creation

**File:** `reader/readers/streaming_table_reader.py`

Simpler than JSON reader—just reads from existing table:

```python
class StreamingTableReader(BaseReader):
    def read(self) -> DataFrame:
        # Read from Bronze streaming table
        return self.config.spark.readStream.table(self.config.source_path)
        # Source: ctl_dev_bronze.chimeradb.callers
```

#### Step 6: Transformer Creation

**File:** `transformer/transformers/time_append_transformer.py`

Now transformers are active—adds audit timestamp:

```python
class TimeAppendTransformer(BaseTransformer):
    def _transform(self, df: DataFrame) -> DataFrame:
        # Add dbx_load_ts column with current timestamp
        return df.withColumn("dbx_load_ts", F.current_timestamp())
```

**Purpose:** Track when each record was processed into Silver layer—essential for troubleshooting and understanding data freshness.

#### Step 7: Loader Registration (CDC Flow)

**File:** `loader/loaders/merge_loader.py`

The merge loader orchestrates a three-step CDC flow:

```python
class MergeLoader(BaseLoader):
    def build_and_register(self, reader, transformer):
        # Construct view name (sanitized)
        view_name = f"{self.config.table}_view"
        full_view_name = f"{self.config.catalog}_{self.config.schema}_{view_name}"
        # Result: "ctl_dev_silver_chimeradb_callers_view"
        
        # Step 1: Register target Silver table
        StreamingTableBuilder.register_streaming_table(self.config)
        
        # Step 2: Register view with transformed data
        StreamingTableBuilder.register_view(self.config, reader, transformer, full_view_name)
        
        # Step 3: Register CDC flow (view → Silver table)
        target_table = f"{self.config.catalog}.{self.config.schema}.{self.config.table}"
        StreamingTableBuilder.register_cdc_flow(
            target=target_table,  # ctl_dev_silver.chimeradb.callers
            source=full_view_name,  # View with transformed data
            keys=self.config.primary_keys,  # [id]
            sequence_by=self.config.sequence_by  # [enqueue_time]
        )
```

**File:** `loader/streaming_table_builder.py`

```python
class StreamingTableBuilder:
    @classmethod
    def register_view(cls, config, reader, transformer, view_name):
        # Define view that applies transformations
        @dp.view(name=view_name)
        def view():
            df = reader.read()  # Read from Bronze table
            if transformer:
                df = transformer.transform()(df)  # Add dbx_load_ts
            return df
    
    @classmethod
    def register_cdc_flow(cls, target, source, keys, sequence_by):
        # Build sequence column
        if len(sequence_by) == 1:
            sequence_col = col(sequence_by[0])
        else:
            sequence_col = struct(*[col(c) for c in sequence_by])
        
        # Register CDC flow with DLT
        dp.create_auto_cdc_flow(
            flow_name=f"{target.replace('.', '_')}_cdc_flow",
            target=target,  # Silver table
            source=source,  # View with transformed data
            keys=keys,  # Primary key for deduplication
            sequence_by=sequence_col  # Order changes (latest wins)
        )
```

**How CDC works:**
- `keys` (primary_keys) - Determines record uniqueness (e.g., `id`)
- `sequence_by` - Determines order of changes (e.g., `enqueue_time`)
- DLT automatically handles INSERT, UPDATE, DELETE operations
- Late-arriving data handled correctly based on sequence column
- Deduplicates records with same primary key, keeping latest by sequence

#### Silver Layer Summary

**What was registered:**
1. Streaming table: `ctl_dev_silver.chimeradb.callers`
2. View: `ctl_dev_silver_chimeradb_callers_view` (Bronze data + transformations)
3. CDC flow: View → Silver table (intelligent merge/upsert)

**Execution flow:**
```
Bronze Table → StreamingTableReader → TimeAppendTransformer → View → CDC → Silver Table
```

**Result when pipeline runs:**
- Reads continuously from Bronze table
- Adds `dbx_load_ts` timestamp column
- Applies CDC merge logic:
  - New records (new `id`) → INSERT
  - Existing records (same `id`, newer `enqueue_time`) → UPDATE
  - Maintains latest state of each record
  - No duplicates

---

### Critical Concepts

#### Registration vs Execution

**Framework does NOT execute data operations!**

The framework's job is to **register pipeline definitions** with DLT. DLT then:
- Analyzes dependencies between tables
- Creates an execution DAG (Directed Acyclic Graph)
- Parallelizes independent tables
- Executes streaming reads, transformations, and writes
- Manages checkpointing and recovery

**What framework does:**
- ✅ Registers table definitions
- ✅ Registers data flows
- ✅ Defines transformations
- ❌ Does NOT read/write data

#### Streaming vs Batch

All operations use **streaming semantics**:
- `spark.readStream` (not `spark.read`)
- Continuous micro-batch processing
- Exactly-once processing guarantees
- Checkpoint-based recovery
- Automatic handling of late-arriving data

#### Module Responsibilities

| Module | Purpose | Input | Output |
|--------|---------|-------|--------|
| **Entry** | Load YAML, split tables | YAML path | Table configs |
| **Coordinator** | Orchestrate factories | Table config | Executes pipeline |
| **Config** | Parse YAML → PipelineConfig | YAML dict | Structured config |
| **Reader** | Connect to sources | PipelineConfig | Streaming DataFrame |
| **Transformer** | Transform DataFrames | DataFrame | Transformed DataFrame |
| **Loader** | Register DLT definitions | Reader + Transformer | DLT registrations |

---

## Architecture Evolution: Building on Wakanda's Foundation

### Overview
This section explores how the DLT Framework builds on lessons learned from Wakanda, preserving proven patterns while adopting modern streaming and modularity paradigms.

### Wakanda's Architecture

**Pipeline Flow:**
```
Raw (S3 Parquet) → Landing (PlatformDBFullLoad) → Transformation (PlatformDBJob) → Export
```

**Core Strengths:**
1. **Reliable Batch Processing**
   - Proven full load patterns with JDBC and Parquet
   - Battle-tested `ThreadPoolExecutor` for parallelization
   - Predictable resource usage patterns

2. **Mature CDC Implementation**
   - Custom merge logic using `DeltaTable.merge()`
   - MD5 hash-based change detection for data validation
   - Explicit control over merge conditions

3. **Comprehensive Job Orchestration**
   - `PlatformDBFullLoad`: Handles raw → landing (~300 lines)
   - `PlatformDBJob`: Handles landing → transformation (~200 lines)
   - Complete ownership of reading, transformation, writing, and monitoring

4. **Production-Grade Transformation Library**
   - 6+ proven transformation strategies (decrypt, scrub, cast, redact, VRD, phone trim)
   - Function composition pattern: `df.transform(decrypt).transform(scrub).transform(cast)`
   - Strategy factory pattern for extensibility

5. **Operational Excellence**
   - Sophisticated table categorization ("small" vs "big") with optimized settings
   - Deep Datadog integration for monitoring and alerting
   - Fine-grained cache/unpersist management for performance


### Datadog Operational Metrics

A minimal set of metrics is now emitted per‑table when the monitoring block is
enabled in the unified YAML.  The implementation lives under
`src/pipeline_framework/monitoring` and consists of:

* ``DatadogMetric`` dataclass for serialising points to the v2 `series` API.
* ``MonitoringClient`` that reads the API key from a Databricks secret scope,
  validates the connection on instantiation, and handles retries on transient
  errors.
* ``OperationalMetric`` context manager which captures duration and allows
  callers to register counts or success/failure events.  Loaders wrap their
  registration logic with this manager so that every table causes a batch of
  metrics to be pushed.

Typical YAML configuration:

```yaml
monitoring:
  enabled: true
  datadog_secret_scope: "datadog"
  datadog_secret_key: "api-key"
  labels:
    service: "alchemy-pipeline"
    env: "${env}"
    workspace: "${workspace}"
```

When the API is unreachable the client factory simply returns ``None`` and
calls to ``OperationalMetric.send_metrics`` are no-ops; pipeline execution is
never blocked by monitoring.

The unit tests in ``tests/unit/monitoring_test.py`` cover serialization,
retry behaviour, and the no-op path when the client is missing.

### DLT Framework Evolution

**Pipeline Flow:**
```
Raw (S3 JSON) → Bronze (Auto Loader + Append) → Silver (Streaming Table + CDC)
```

**Evolutionary Improvements:**
1. **Streaming-First Architecture**
   - Builds on batch patterns with native DLT streaming
   - Continuous micro-batch ingestion reduces latency
   - Preserves exactly-once semantics

2. **Platform-Native CDC**
   - Adopts Databricks' optimized `apply_changes` API
   - Leverages platform-managed UPSERT operations
   - Sequence-based ordering simplifies change tracking

3. **Modular Component Design**
   - Extracts Reader, Transformer, Loader as independent components
   - Each component 20-50 lines of focused logic
   - YAML-driven configuration reduces code changes

4. **Extensible Transformation Framework**
   - **Plans to port Wakanda's transformation library**
   - Pluggable transformers via factory pattern
   - Will include: decrypt, scrub, cast, redact, VRD, phone trim

5. **Platform-Managed Orchestration**
   - DLT handles DAG execution and parallelization automatically
   - Native DLT UI provides lineage and monitoring
   - Platform manages checkpoints and recovery

### Architectural Trade-offs

| Dimension | Wakanda (Current) | DLT Framework (Evolution) | Consideration |
|-----------|-------------------|---------------------------|---------------|
| **Processing Model** | Batch (proven at scale) | Streaming (lower latency) | Streaming better for real-time, batch for bulk loads |
| **CDC Approach** | Custom merge + MD5 validation | Platform CDC | Platform CDC simpler, custom gives more control |
| **Code Structure** | ~500 lines per pipeline | ~50 lines YAML + reusable components | Modular enables parallel dev, consolidated has full context |
| **Parallelization** | Manual `ThreadPoolExecutor` | DLT DAG-based parallelization | DLT automatically parallelizes independent tables |
| **Schema Evolution** | `mergeSchema=true` | Auto Loader + DLT | Both handle evolution, Auto Loader more proactive |
| **New Table Setup** | Python code + config | YAML entry | YAML faster for simple cases, code better for complex |
| **Transformation Library** | 6+ proven strategies (decrypt, scrub, redact, cast, VRD, phone trim) | Planned port of Wakanda library | **Port Wakanda transformers to maintain capabilities** |
| **Observability** | Deep Datadog integration | DLT UI + lineage | Both valuable, can coexist |
| **Error Handling** | Explicit try/except control | DLT retry policies | Different approaches, both effective |
| **Resource Management** | Manual cache/unpersist | Platform-managed | Trade-off: control vs automation |
| **Incremental Logic** | MD5 hash validation | Sequence-based CDC | Simpler with sequence columns |
| **Testing** | Comprehensive unit tests | Component-based testing | Both patterns supported |

### Evolution Strategy

**Phase 1: New Streaming Workloads**
- Deploy DLT Framework for new real-time data sources
- Port foundational transformers (decrypt, cast, redact) from Wakanda
- Validate platform CDC with non-PII tables

**Phase 2: Transformation Library Parity**
- Complete port of all Wakanda transformers (scrub, VRD, phone trim)
- Maintain Wakanda's transformation patterns and test coverage
- Ensure PII handling meets same compliance standards

**Phase 3: Gradual Migration**
- Migrate append-only tables to validate deployment patterns
- Move CDC tables without complex transformations
- Keep Wakanda running in parallel during validation

**Phase 4: Coexistence**
- DLT Framework: Streaming ingestion and simple transformations
- Wakanda: Batch full loads and specialized processing where needed
- Both systems complement each other based on workload characteristics

### Summary

**DLT Framework Evolution Benefits:**
1. ✅ Modular architecture enables parallel development
2. ✅ YAML configuration accelerates table onboarding
3. ✅ Platform-managed CDC simplifies incremental processing
4. ✅ Native DLT monitoring and lineage
5. ✅ Auto-scaling reduces operational overhead

**What We're Preserving from Wakanda:**
1. 🔄 Battle-tested transformation strategies (decrypt, scrub, redact, cast, VRD, phone trim)
2. 🔄 Comprehensive PII handling patterns
3. 🔄 Operational monitoring practices (adapting Datadog integration)
4. 🔄 Batch processing patterns for full load scenarios

**Path Forward:**
The DLT Framework represents an **evolution, not a replacement**. We're adopting modern streaming patterns and modularity while **building on Wakanda's proven foundation**. Both systems will coexist, each serving workloads where they excel:
- **DLT Framework:** Streaming ingestion, real-time CDC, rapid table deployment
- **Wakanda:** Batch full loads, complex transformation orchestration, specialized processing

As we port Wakanda's transformation library and operational patterns, the DLT Framework will gradually handle more workload types while maintaining the quality standards Wakanda established.

---

## Proposed Architecture Simplifications

### Areas for Improvement

1. **Transformation Library Parity**
   - Current: Only 1 transformer (`TimeAppendTransformer`)
   - Need: Port Wakanda's 6+ proven transformers (decrypt, scrub, redact, cast, VRD, phone trim)
   - **Priority:** Required before handling PII/encryption workloads

2. **Loader Simplification**
   - Redundant `create_streaming_table` in MergeLoader
   - View creation not always necessary
   - Complex flow for simple appends

3. **Naming Ambiguity**
   - Generic names like "framework.py", "main.py" don't convey purpose
   - "Loader" implies data persistence, but actually orchestrates pipeline
   - "Interpreter" is unclear (really a config parser)

4. **Component Explosion**
   - 4-layer abstraction (Interpreter → Reader → Transformer → Loader)
   - Could consolidate to 3 layers without losing flexibility

---

## Detailed Simplification Recommendations

### Category 1: Critical Path Optimizations (High Impact, Low Risk)

#### 🔥 Simplification #2: Consolidate Config Builder into Coordinator

**Current Architecture:**
```
pipeline_entry.py → Coordinator → ConfigBuilder → PipelineConfig → Reader/Transformer/Loader
```

**Issue:** The "ConfigBuilder" layer is thin (just YAML parsing + config building). It adds cognitive overhead without significant value.

**Simplified Architecture:**
```
pipeline_entry.py → Coordinator (with config parsing) → PipelineConfig → Reader/Transformer/Loader
```

**Consolidation Strategy:**

**Before (4 files):**
```
config/
├── base_interpreter.py         # Abstract BaseConfigBuilder
├── interpreter_factory.py      # Factory
├── interpreters/
│   └── default_interpreter.py  # YAMLConfigBuilder implementation
└── pipeline_config.py          # Dataclass
```

**After (1 file):**
```
config/
└── pipeline_config.py          # Dataclass + builder pattern
```

**Refactored `pipeline_config.py`:**
```python
@dataclass
class PipelineConfig:
    """Pipeline configuration with built-in parsing"""
    table: str
    catalog: str
    schema: str
    reader: str
    loader: str
    # ... other fields
    
    @classmethod
    def from_yaml(cls, config: dict, spark) -> 'PipelineConfig':
        """Parse YAML config and build PipelineConfig"""
        pipeline = config['pipeline']
        table_cfg = pipeline['table']
        
        # Build specs based on reader type
        json_spec = None
        if table_cfg.get('reader') == 'json':
            json_spec = JSONSpec(
                options=table_cfg.get('otherproperties', {})
            )
        
        return cls(
            table=table_cfg['table'],
            catalog=pipeline.get('catalog'),
            schema=pipeline.get('schema'),
            reader=table_cfg.get('reader'),
            loader=table_cfg.get('loader'),
            transformers=table_cfg.get('transformers', []),
            primary_keys=table_cfg.get('primary_keys', []),
            sequence_by=table_cfg.get('sequence_by'),
            source_path=table_cfg.get('source_path'),
            table_properties=table_cfg.get('table_properties', {}),
            json_spec=json_spec,
            spark=spark
        )
```

**Updated `pipeline_coordinator.py`:**
```python
class StreamingPipelineCoordinator:
    def run(self):
        # Step 1: Parse config directly (no config builder layer)
        config = PipelineConfig.from_yaml(self.config, self.spark)
        
        # Step 2: Create reader
        reader = create_reader(config)
        
        # Step 3: Create transformer pipeline
        transformer = create_transformer_pipeline(config.transformers, config)
        
        # Step 4: Create pipeline loader and execute
        loader = create_pipeline_loader(config)
        loader.build_and_register(reader, transformer)
```

**Impact:**
- **Files Removed:** 3 files (base_interpreter.py, interpreter_factory.py, default_interpreter.py)
- **Complexity:** -25% (one less abstraction layer)
- **Maintainability:** Easier (config parsing logic in one place)
- **Extensibility:** Still easy (add new specs to PipelineConfig.from_yaml)

**Implementation Checklist:**
- [ ] Add `from_yaml()` class method to PipelineConfig
- [ ] Update pipeline_coordinator.py to use PipelineConfig.from_yaml()
- [ ] Remove config builder files (base_interpreter.py, interpreter_factory.py, default_interpreter.py)
- [ ] Update all imports
- [ ] Update documentation

---

### Category 2: Developer Experience Improvements (Medium Impact, Low Risk)

#### 📝 Simplification #4: Improve Naming Conventions

**Current Naming Issues:**

Many class, method, and file names are either too generic or too vendor-specific (tied to "DLT" branding). Names should reflect the **true purpose** - streaming data pipelines - not vendor terminology that may change.

**Revised Naming Philosophy:**
- Focus on **what the code does**, not vendor-specific branding
- Use **streaming pipeline** semantics consistently
- Maintain **platform-agnostic** naming where possible
- Reserve vendor-specific terms for actual platform interactions only

**Proposed Naming Improvements:**

| Current Name | Improved Name | Rationale |
|--------------|---------------|-----------|
| **Core Files** | | |
| `main.py` | `pipeline_entry.py` | Clear entry point, platform-agnostic |
| `framework.py` | `pipeline_coordinator.py` | Coordinates components, not just orchestrates |
| `loaderutil.py` | `streaming_table_builder.py` | Builds streaming table definitions (true purpose) |
| | | |
| **Classes** | | |
| `DLTFramework` | `StreamingPipelineCoordinator` | Reflects streaming nature, not vendor |
| `BaseInterpreter` | `BaseConfigBuilder` | Builds config objects, not just parses |
| `DefaultInterpreter` | `YAMLConfigBuilder` | Builds from YAML (builder pattern) |
| `TransformerRunner` | `TransformerPipeline` | Pipeline conveys chaining + execution |
| `DLTLoader` (utility) | `StreamingTableBuilder` | Builds table definitions for streaming |
| **Loader Classes** | | |
| `BaseLoader` | `BasePipelineLoader` | Loads pipeline definitions, not just data |
| `AppendLoader` | `AppendPipelineLoader` | Consistent pattern |
| `MergeLoader` | `MergePipelineLoader` | Consistent pattern |
| | | |
| **Methods** | | |
| `interpret()` | `build_config()` | Builds structured config objects |
| `split_tables()` | `create_table_configs()` | Creates individual config per table |
| `load()` (in Loader) | `build_and_register()` | Builds definitions + registers with platform |
| `create_append()` | `build_append_flow()` | Builds append flow definition |
| `create_streaming_table()` | `register_streaming_table()` | Registers with platform (doesn't create data) |
| `create_view()` | `register_view()` | Registers view definition |
| `create_auto_cdc_flow()` | `register_cdc_flow()` | Registers CDC flow definition |
| | | |
| **Factory Methods** | | |
| `create_interpreter()` | `create_config_builder()` | Consistent with class rename |
| `create_reader()` | `create_reader()` | Clear - keep as-is |
| `create_transformers()` | `create_transformer_pipeline()` | Returns chained pipeline |
| `create_loader()` | `create_pipeline_loader()` | Creates loader for pipeline definitions |

**Key Improvements:**

1. **Platform-Agnostic Core**: Removed "DLT" prefix from framework classes - the framework is about streaming pipelines, not vendor branding
2. **Builder Pattern Recognition**: Changed "Parser" to "Builder" - it constructs complex objects, not just parses text
3. **Streaming Semantics**: Use "Streaming" prefix where relevant to emphasize pipeline nature
4. **Register vs Create**: Methods that define platform objects use "register" (accurate) vs "create" (implies data creation)
5. **Pipeline Context**: Added "Pipeline" to loaders to clarify they build entire pipeline definitions
6. **Coordinator vs Orchestrator**: "Coordinator" is more accurate - coordinates between factories, doesn't orchestrate execution
7. **Consistent Factory Pattern**: All factory methods use `create_*` consistently

**Naming Philosophy Applied:**

- **Files**: Domain noun describing purpose (not vendor terms)
- **Classes**: Purpose + role (Builder/Coordinator/Loader/Pipeline)
- **Factory Methods**: `create_*` pattern consistently
- **Instance Methods**: Precise verbs (`build_`, `register_`, not generic `execute_`)
- **Vendor Terms**: Only in actual platform interaction code, not framework architecture

**Impact:**
- **Vendor Independence:** -100% coupling to DLT branding, easier future platform changes
- **Semantic Clarity:** Names reflect true purpose (streaming, building, registering)
- **Onboarding Time:** -40% (clearer purpose-driven names)
- **Code Reviews:** Easier (reviewers understand what code does, not just vendor API)
- **Maintenance:** Less cognitive load, clearer responsibilities

**Implementation Checklist:**
- [ ] Add `build_config()` method to config builders
- [ ] Rename core framework classes to remove "DLT" prefix
- [ ] Update loaderutil.py → streaming_table_builder.py
- [ ] Rename methods to use `register_*` for platform interactions
- [ ] Update all imports and references
- [ ] Create migration guide with old → new name mappings
- [ ] Update YAML configs if any reference class names
- [ ] Update documentation throughout
- [ ] Communicate changes to team with rationale

---

### Category 3: Strategic Enhancements (Preparing for Scale)

#### 🎯 Enhancement #5: Adopt Wakanda's Transformation Library

**Current State:**
- **DLT Framework:** 1 transformer (TimeAppendTransformer)
- **Wakanda:** 6 mature transformers (400+ lines of proven, production-tested logic)

**What We're Adopting:**
Wakanda's transformation library represents years of production refinement handling:
- PII scrubbing (GDPR compliance)
- Encryption/decryption (security requirements)
- Phone number normalization (data quality)
- Field redaction (privacy controls)
- VRD redaction (voluntary data removal)
- Type casting (schema enforcement)

**Adoption Strategy:**

**Phase 1: Core Transformers**
```python
# Preserve Wakanda's proven patterns:
1. DecryptionAES256CBCTransformationStrategy → DecryptTransformer
2. DefaultCastColumnTypeStrategy → CastTransformer
3. RedactFieldsTransformationStrategy → RedactTransformer
```

**Phase 2: Streaming Adaptation**
```python
# Adapt for streaming context while preserving logic:
4. ScrubbingTransformationStrategy → ScrubTransformer
5. TrimPhoneNumberTransformationStrategy → PhoneTrimTransformer
6. VrdRedactionTransformationStrategy → VRDTransformer
```

**Phase 3: Performance Optimization**
```python
# Optimize for streaming batch processing:
7. BatchScrubbingTransformationStrategy → BatchScrubTransformer
```

**Example Adoption (DecryptTransformer):**
```python
# transformer/transformers/decrypt_transformer.py
# Preserving Wakanda's decryption logic in modular format
from transformer.base_transformer import BaseTransformer
from config.pipeline_config import PipelineConfig
from utils.secret_manager import get_secret_from_aws_secret_manager
from decryptor.decrypt_strategy import AES256CBCDecryptStrategy, DecryptionContext
import pyspark.sql.functions as F
from pyspark.sql.types import StringType

class DecryptTransformer(BaseTransformer):
    """Decrypts specified columns using AES256CBC"""
    
    def __init__(self, config: PipelineConfig):
        self.config = config
        
        # Get encryption key from AWS Secrets Manager
        encryption_key = get_secret_from_aws_secret_manager(
            config.encryption_key_secret_arn,
            config.encryption_key_aws_region
        )
        
        # Set up decryption context
        aes_dc = DecryptionContext(
            strategy=AES256CBCDecryptStrategy(encryption_key=encryption_key)
        )
        
        # Create UDF for decryption
        self.decrypt_udf = F.udf(
            lambda payload: aes_dc.decrypt_ctl_payload(encrypted_payload=payload),
            StringType()
        )
    
    def _transform(self, df: DataFrame) -> DataFrame:
        # Get columns to decrypt from config
        columns_to_decrypt = self.config.decrypt_columns
        
        if columns_to_decrypt:
            for column in columns_to_decrypt:
                df = df.withColumn(column, self.decrypt_udf(F.col(column)))
        
        return df
```

**YAML Configuration:**
```yaml
tables:
  - table: actors
    reader: streaming_table
    transformers:
      - time_append
      - decrypt        # ← New transformer
    loader: merge
    decrypt_columns: [email, phone, address]  # ← Config for transformer
    encryption_key_secret_arn: arn:aws:secretsmanager:...
    encryption_key_aws_region: us-east-1
```

**Impact:**
- **Capability Continuity:** Maintains Wakanda's PII/encryption handling standards
- **Production Ready:** Reuses proven, compliant transformation logic
- **Reduced Risk:** Adopting battle-tested code, not rewriting from scratch
- **Team Expertise:** Leverages existing knowledge of transformation patterns

**Implementation Checklist:**
- [ ] Adopt DecryptTransformer (Phase 1)
- [ ] Adopt CastTransformer (Phase 1)
- [ ] Adopt RedactTransformer (Phase 1)
- [ ] Validate with Wakanda's test suite
- [ ] Adapt ScrubTransformer for streaming (Phase 2)
- [ ] Adapt PhoneTrimTransformer for streaming (Phase 2)
- [ ] Adapt VRDTransformer for streaming (Phase 2)
- [ ] Integrate into transformer_factory.py
- [ ] Document transformation patterns

---

### Category 4: Data Integrity & Quality

#### 🛡️ Data Integrity Guarantees

With the proposed simplifications, data integrity is **preserved and enhanced**:

**1. Exactly-Once Semantics**
- DLT's `apply_changes` has built-in idempotency
- Duplicate events automatically deduplicated by primary keys
- No risk of double-processing

**2. ACID Transactions**
- Delta Lake ensures atomic writes
- Table creation and data insertion in single transaction
- Rollback on failure

**3. CDC Ordering**
- `sequence_by` ensures correct event ordering
- Late-arriving data handled correctly
- No out-of-order updates

**4. Schema Evolution**
- Auto Loader + DLT handle schema changes safely
- Backward-compatible additions only
- Forward-compatible with `mergeSchema`

**5. Checkpointing**
- DLT maintains offsets for streaming sources
- No data loss on restarts
- Fault-tolerant by design

**6. Quality Checks (Future Enhancement)**
- DLT expectations for data quality
- Quarantine bad data instead of failing
- Monitor quality metrics over time
