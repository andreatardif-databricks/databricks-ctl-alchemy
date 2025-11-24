# DLT Framework - YAML-Driven Delta Live Tables Pipeline# YAML-Based DLT Ingestion Framework



## Overview## Overview



A YAML-driven framework for building Databricks Delta Live Tables (DLT) pipelines using a modular factory pattern. The framework provides a declarative approach to defining data ingestion pipelines with support for multiple data sources, transformations, and loading patterns.This framework provides a YAML-driven approach to building Databricks Delta Live Tables (DLT) ingestion pipelines. The YAML configuration file serves as the single entry point, defining all components necessary to create a complete data pipeline including catalog/schema/table specifications, data sources, transformations, and loading strategies.



## Architecture## Architecture



The framework uses a modular factory pattern with four core components:The framework is structured around a modular factory pattern with the following core components:



1. **Interpreter**: Parses YAML configuration and creates structured specification objects- **main.py**: Entry point that parses the YAML configuration and orchestrates pipeline execution

2. **Reader**: Connects to data sources and reads data as Spark DataFrames- **framework.py**: Core orchestration layer containing factory classes for each pipeline component

3. **Transformer**: Applies data transformations in sequence

4. **Loader**: Orchestrates the pipeline and persists data using DLT## Folder Structure



### Entry Points```

dlt-framework/

- **main.py**: Entry point that loads YAML config, splits tables, and orchestrates pipeline execution├── main.py                          # Entry point and orchestration (example runner)

- **framework.py**: Core `DLTFramework` class that coordinates all factories├── framework.py                     # High-level delegators for factories

├── interpreters/                    # Interpreter implementations and factory

## Folder Structure│   ├── interpreter_type.py          # canonical interpreter type strings

│   ├── interpreter_factory.py       # create_interpreter(config)

```│   ├── base_interpreter.py

dlt_framework/│   ├── private_ai_interpreter.py

├── main.py                          # Entry point - loads YAML and splits tables│   └── schema_interpreter.py

├── framework.py                     # DLTFramework class - orchestrates pipeline├── readers/                         # Data source readers and factory

││   ├── reader_type.py               # canonical reader type strings

├── config/                          # Configuration and interpretation│   ├── reader_factory.py            # create_reader(reader_type, config)

│   ├── base_interpreter.py          # Abstract BaseInterpreter│   ├── base_reader.py

│   ├── interpreter_factory.py       # create_interpreter(config)│   ├── kafka_reader.py

│   ├── pipeline_config.py           # PipelineConfig dataclass│   ├── parquet_reader.py

│   ├── interpreters/│   └── delta_reader.py

│   │   └── default_interpreter.py   # DefaultInterpreter implementation├── transformers/                    # Transformers and factory

│   └── specs/│   ├── transformer_type.py         # canonical transformer type strings

│       ├── kafka_spec.py            # KafkaSpec dataclass│   ├── transformer_factory.py      # create_transformers(transformer_list, configs)

│       └── json_spec.py             # JSONSpec dataclass│   ├── base_transformer.py

││   ├── private_ai_transformer.py

├── reader/                          # Data source readers│   └── data_quality_transformer.py

│   ├── base_reader.py               # Abstract BaseReader├── loaders/                         # Loaders and factory

│   ├── reader_factory.py            # create_reader(config)│   ├── loader_type.py               # canonical loader type strings

│   └── readers/│   ├── loader_factory.py            # create_loader(loader_type, config)

│       ├── json_cloudfiles_reader.py       # JSON CloudFiles/Auto Loader│   ├── base_loader.py

│       └── streaming_table_reader.py       # DLT streaming table reader│   ├── delta_loader.py

││   └── dlt_loader.py

├── transformer/                     # Data transformations├── config/                          # Configuration examples

│   ├── base_transformer.py          # Abstract BaseTransformer│   └── chimera

│   ├── transformer_factory.py       # create_transformers(list, config)│       ├── bronze_layer.yaml

│   ├── transformerrunner.py         # TransformerRunner for chaining│       └── silver_layer.yaml

│   └── transformers/│

│       └── time_append_transformer.py      # Adds dbx_load_ts timestamp│

│└── README.md

├── loader/                          # Data persistence```

│   ├── base_loader.py               # Abstract BaseLoader

│   ├── loader_factory.py            # create_loader(config)## YAML Configuration Example

│   ├── loaderutil.py                # DLTLoader utility class

│   └── loaders/```yaml

│       ├── append_loader.py         # Append-only loaderpipeline:

│       └── merge_loader.py          # CDC/merge loader  catalog: my_catalog

│  schema: my_schema

└── yaml/                            # Example configurations  table_template: &table_template

    └── chimera/    reader: kafka

        ├── bronze.yml               # Bronze layer example    config: default          # looks up pipeline.configs.default

        └── silver.yml               # Silver layer example    transformers: [private_ai_transformer, data_quality_transformer]

```    loader: dlt_merge

  tables:

## YAML Configuration    - table: my_table

      pk: [id]                 # primary key(s) to be passed to the loader

### Basic Structure      sort_key: abv             # optional sort key

      other_properties:

```yaml        kafka:

pipeline:           topic: abc

  catalog: my_catalog      <<: *table_template

  schema: my_schema```

  

  # Table template with common settings### Core Components

  table_template: &table_template

    interpreter: default#### Interpreter Factory

    reader: jsonThe Interpreter package exposes an abstract `BaseInterpreter` and a factory function `create_interpreter(config)` which returns an interpreter instance based on the provided config. Interpreters normalize and enrich the YAML configuration for downstream components.

    transformers: [time_append]

    loader: append- **Private AI Interpreter**: Parses private AI transformer configurations including filter settings, privacy thresholds, and masking rules defined in the YAML

  - **Schema Interpreter**: Handles custom schema definitions and data type mappings

  tables:

    - table: my_table - Function: `create_interpreter(configs: dict)`

      source_path: s3://bucket/path - Input: `configs` (required) — a mapping or ordered structure that contains the transformer definitions and any transformer-specific options. The factory will construct transformers from this single `configs` argument; a separate `transformer_list` is not required.

      <<: *table_template - Output: list of `BaseTransformer` instances in the order implied by `configs` (configs must preserve ordering when order matters)

```Factory contract:

- Function: `create_interpreter(config)`

### Complete Example (Bronze Layer)- Input: a `config` dict containing all necessary configuration (the Interpreter may create wrapper classes such as `kafka_spec`, `dataspec_`, etc. that encapsulate source-specific settings like broker/topic for Kafka)

- Output: instance of a subclass of `BaseInterpreter` implementing `interpret()`

```yaml

pipeline:The Interpreter is responsible for creating structured specification objects (e.g., `kafka_spec` with topic/broker details) from the YAML configuration, which are then consumed by downstream factories.

  catalog: ctl_dev_bronze

  schema: chimeradb#### Reader Factory

  The Reader package exposes an abstract `BaseReader` and a factory `create_reader(reader_type, config)` which returns a concrete reader instance.

  table_template: &table_template

    reader: jsonSupported readers include Kafka, Parquet and Delta. The factory accepts several synonyms; for example `"kafka"` and `"kafka_topic"` both map to the Kafka reader.

    loader: append

    interpreter: defaultFactory contract:

  - Function: `create_reader(config)`

  tables:- Input: a `config` dict containing all necessary configuration including reader type and source-specific settings (e.g., Kafka topic/brokers). The config is typically produced by the Interpreter which creates spec objects like `kafka_spec`.

    - table: callers- Output: instance of a subclass of `BaseReader` implementing `read()`

      source_path: s3://redpanda-ingest-raw/public/callers

      <<: *table_templateThe factory extracts the reader type from the config and instantiates the appropriate reader class.

```

Canonical names / synonyms (examples):

### Complete Example (Silver Layer with CDC)- kafka, kafka_topic -> KafkaReader

- parquet, parquet_file -> ParquetReader

```yaml- delta, delta_table -> DeltaReader

pipeline:

  catalog: ctl_dev_silverReaders should return data in a uniform form (for production this will typically be a Spark DataFrame; the minimal stubs return placeholder values).

  schema: chimeradb

  #### Transformer Factory

  table_template: &table_template  

    interpreter: defaultThe Transformer package exposes an abstract `BaseTransformer` and a factory `create_transformers(configs)` which returns an ordered list of transformer instances. Each transformer must subclass `BaseTransformer` and implement `transform(df)`.

    reader: streaming_table

    transformers: [time_append]Factory contract:

    loader: merge- Function: `create_transformers(configs)`

    - Input: a `configs` dict (required) containing all transformer definitions and their configurations. The Interpreter produces this structure with all necessary transformer specs.

  tables:- Output: list of `BaseTransformer` instances in the order specified by the config

    - table: callers

      source_path: ctl_dev_bronze.chimeradb.callersCanonical names / synonyms (examples):

      primary_keys: [id]- private_ai, private_ai_transformer -> PrivateAITransformer

      sequence_by: [enqueue_time]- data_quality, data_quality_transformer -> DataQualityTransformer

      <<: *table_template

```Transformers are applied sequentially: the output of one `transform()` is passed to the next.



### Configuration Fields#### Loader Factory

The Loader package exposes an abstract `BaseLoader` and a factory `create_loader(loader_type, config)` which returns a concrete loader instance. All loader implementations inherit from `BaseLoader` and implement `load(df)`.

#### Pipeline Level

- `catalog`: Target catalog nameFactory contract:

- `schema`: Target schema name- Function: `create_loader(config)`

- `table_template`: YAML anchor for common table settings- Input: a `config` dict containing all necessary configuration including loader type and load-specific settings (e.g., merge keys, expectations)

- Output: instance of a subclass of `BaseLoader` implementing `load(df)`

#### Table Level

- `table`: Table nameCanonical names / synonyms (examples):

- `source_path`: Source location (S3 path or table name)- merge, dlt_merge -> DLTLoader (merge/upsert semantics)

- `reader`: Reader type (`json`, `streaming_table`)- dlt_append, append -> DLTLoader (append semantics)

- `loader`: Loader type (`append`, `merge`, `dlt_merge`, `cdc`)- delta_kill_fill, kill_fill -> DeltaLoader (replace / kill-and-fill semantics)

- `interpreter`: Interpreter type (default: `default`)

- `transformers`: List of transformer names (e.g., `[time_append]`)Loaders perform the final persistence step. In production these will call the appropriate Delta/DLT APIs; stub implementations return informative messages.

- `primary_keys`: Primary key columns for CDC/merge loaders

- `sequence_by`: Columns for ordering changes in CDC operations---

- `table_properties`: Additional DLT table properties

- `table_schema`: Explicit schema (optional, otherwise inferred)## Factory function reference

- `otherproperties`: Source-specific configuration (Kafka, JSON options)Use these high-level helpers (they delegate to the package factories):



## Core Components- `create_interpreter(config)`

  - Input: config dict containing interpreter settings and YAML configuration

### 1. Interpreter  - Output: `BaseInterpreter` instance that produces structured spec objects (e.g., `kafka_spec`, `dataspec_`)



**Purpose**: Parse YAML configuration and create structured `PipelineConfig` objects with source-specific specs.- `create_reader(config)`

  - Input: config dict with reader type and source-specific configuration (produced by Interpreter)

**Factory**: `create_interpreter(config) -> BaseInterpreter`  - Output: `BaseReader` instance



**Implementations**:- `create_transformers(configs)`

- `DefaultInterpreter`: Standard interpreter that creates `PipelineConfig` from YAML  - Input: configs dict (required) containing transformer definitions and settings

  - Output: list[BaseTransformer]

**PipelineConfig Dataclass**: Contains all structured configuration:

- Table metadata (catalog, schema, table name)- `create_loader(config)`

- Reader/loader configuration  - Input: config dict with loader type and load-specific settings

- Source specs (`kafka_spec`, `json_spec`)  - Output: `BaseLoader` instance

- CDC configuration (primary_keys, sequence_by)

- Spark session referenceAll concrete implementations must inherit from the corresponding abstract base class and implement the required method (`interpret()`, `read()`, `transform()`, `load()`).



**Spec Classes**:**Note on Interpreter and Spec Classes:**

- `KafkaSpec`: Kafka connection settings (bootstrap servers, topic, security)The Interpreter creates wrapper classes for different data sources. For example, when working with Kafka, the Interpreter produces a `kafka_spec` object containing broker addresses, topics, and schemas. These spec objects are passed through the config to the appropriate factories. This design allows you to define source-specific properties in the YAML under sections like:

- `JSONSpec`: JSON reader options for Auto Loader```yaml

kafka:

### 2. Reader  topic: my_topic

  bootstrap_servers: ["server1:9092"]

**Purpose**: Connect to data sources and return Spark DataFrames.```

The Interpreter wraps these into structured spec objects that downstream components consume.

**Factory**: `create_reader(config: PipelineConfig) -> BaseReader`



**Implementations**:

- `JSONCloudFilesReader`: Reads JSON from cloud storage using Auto Loader (cloudFiles format)## Execution Flow

  - Supports schema inference and evolution

  - Reads from `source_path` (S3/cloud storage)```

  - Uses `json_spec.options` for additional configuration┌────────────────────────────────────────────────────────────────────────────┐

- `StreamingTableReader`: Reads from DLT streaming tables│                    YAML-Driven DLT Ingestion Framework                     │

  - Uses `source_path` as table name (catalog.schema.table)│                                                                            │

  - Returns streaming DataFrame│  ┌────────────────┐      ┌──────────────────┐      ┌────────────────┐      │

│  │  Pipeline YAML │      │   Interpreter    │      │   Framework    │      │

**Abstract Method**: `read() -> DataFrame`│  │   Configuration│─────▶│   Produces Specs │◀─────│   Factories    │      │

│  └────────────────┘      └──────────────────┘      └────────────────┘      │

### 3. Transformer│                                    │                                       │

│  ┌─────────────────────────────────┼────────────────────────────────────┐  │

**Purpose**: Apply data transformations to DataFrames.│  │                                  ▼                                   │  │

│  │  ┌──────────────────────────────────────────────────────────────┐    │  │

**Factory**: `create_transformers(transformer_list: List[str], config: PipelineConfig) -> BaseTransformer | None`│  │  │              main.py (Pipeline Orchestrator)                 │    │  │

│  │  │  - Loads YAML configuration                                  │    │  │

**Returns**:│  │  │  - Iterates through pipeline.tables                          │    │  │

- Single transformer if list has one item│  │  └──────────────────────────────────────────────────────────────┘    │  │

- `TransformerRunner` if multiple transformers (chains them)│  │                                  │                                   │  │

- `None` if list is empty│  │    ┌─────────────────────────────┼─────────────────────────────┐     │  │

│  │    │                             ▼                             │     │  │

**Implementations**:│  │    │  For each table in pipeline.tables:                       │     │  │

- `TimeAppendTransformer`: Adds `dbx_load_ts` column with current timestamp│  │    │                                                           │     │  │

│  │    │  ┌────────────────────────────────────────────────┐       │     │  │

**TransformerRunner**: Executes multiple transformers in sequence│  │    │  │  1. Create Interpreter                         │       │     │  │

│  │    │  │     create_interpreter(config)                 │       │     │  │

**Abstract Method**: `_transform(df: DataFrame) -> DataFrame`│  │    │  │     ├─ Returns: BaseInterpreter                │       │     │  │

**Public Method**: `transform() -> Callable[[DataFrame], DataFrame]`│  │    │  │     └─ Produces: kafka_spec, dataspec_, etc.   │       │     │  │

│  │    │  └────────────────────────────────────────────────┘       │     │  │

### 4. Loader│  │    │                       │                                   │     │  │

│  │    │  ┌────────────────────▼────────────────────────────┐      │     │  │

**Purpose**: Orchestrate pipeline execution and persist data using DLT.│  │    │  │  2. Create Reader (Data Source Connector)       │      │     │  │

│  │    │  │     create_reader(config)                       │      │     │  │

**Factory**: `create_loader(config: PipelineConfig) -> BaseLoader`│  │    │  │     ├─ Input: config with type + kafka_spec     │      │     │  │

│  │    │  │     ├─ Factory maps type → Reader class         │      │     │  │

**Implementations**:│  │    │  │     └─ Returns: KafkaReader / ParquetReader /   │      │     │  │

- `AppendLoader`: Creates streaming table with append flow│  │    │  │                 DeltaReader                     │      │     │  │

  - Uses `DLTLoader.create_streaming_table()`│  │    │  │                                                 │      │     │  │

  - Uses `DLTLoader.create_append()`│  │    │  │     reader.read()                               │      │     │  │

- `MergeLoader`: Creates streaming table with CDC flow for merge/upsert│  │    │  │     └─ Returns: DataFrame (Spark)               │      │     │  │

  - Creates streaming table│  │    │  └─────────────────────────────────────────────────┘      │     │  │

  - Creates view with reader + transformers│  │    │                       │                                   │     │  │

  - Applies CDC flow with `create_auto_cdc_flow()`│  │    │  ┌────────────────────▼────────────────────────────┐      │     │  │

│  │    │  │  3. Create Transformers (Pipeline)              │      │     │  │

**DLTLoader Utility Class**:│  │    │  │     create_transformers(configs)                │      │     │  │

- `create_streaming_table()`: Creates DLT streaming table│  │    │  │     ├─ Input: configs dict with transformer     │      │     │  │

- `create_append()`: Creates append flow decorator│  │    │  │     │   definitions from Interpreter            │      │     │  │

- `create_auto_cdc_flow()`: Creates CDC flow for merge operations│  │    │  │     └─ Returns: List[BaseTransformer]           │      │     │  │

- `create_view()`: Creates DLT view for intermediate processing│  │    │  │         • PrivateAITransformer                  │      │     │  │

│  │    │  │         • DataQualityTransformer                │      │     │  │

**Abstract Method**: `load(reader: BaseReader, transformer: BaseTransformer)`│  │    │  │         • [Custom transformers...]              │      │     │  │

│  │    │  │                                                 │      │     │  │

## Execution Flow│  │    │  │     For each transformer:                       │      │     │  │

│  │    │  │       df = transformer.transform(df)            │      │     │  │

```│  │    │  │       └─ Returns: Transformed DataFrame         │      │     │  │

┌─────────────────────────────────────────────────────────────┐│  │    │  └─────────────────────────────────────────────────┘      │     │  │

│                    YAML-Driven DLT Pipeline                 ││  │    │                       │                                   │     │  │

└─────────────────────────────────────────────────────────────┘│  │    │  ┌────────────────────▼────────────────────────────┐      │     │  │

                             ││  │    │  │  4. Create Loader (Orchestrator)                │      │     │  │

                             ▼│  │    │  │     create_loader(config, reader, transformers) │      │     │  │

┌─────────────────────────────────────────────────────────────┐│  │    │  │     ├─ Input: config (from Interpreter) +       │      │     │  │

│  main.py                                                    ││  │    │  │     │   reader + transformers                   │      │     │  │

│  • load_yaml_config(config_path)                            ││  │    │  │     └─ Returns: DLTLoader / DeltaLoader         │      │     │  │

│  • split_tables(config) → separate pipeline per table      ││  │    │  │                                                 │      │     │  │

│  • For each table_config:                                   ││  │    │  │     loader.load()                               │      │     │  │

│    └─ DLTFramework(table_config, spark).run()              ││  │    │  │     └─ Executes @dlt.append def view_table():   │      │     │  │

└─────────────────────────────────────────────────────────────┘│  │    │  │         df = reader.read()                      │      │     │  │

                             ││  │    │  │         df = df.transform(transformer.trans(df))│      │     │  │

                             ▼│  │    │  │         return df                               │      │     │  │

┌─────────────────────────────────────────────────────────────┐│  │    │  └─────────────────────────────────────────────────┘      │     │  │

│  framework.py: DLTFramework.run()                           ││  │    │                                                           │     │  │

│                                                             ││  │    └───────────────────────────────────────────────────────────┘     │  │

│  Step 1: Interpret Configuration                            ││  │                                                                      │  │

│    interpreter = create_interpreter(config)                 ││  │  Key Design Principles:                                              │  │

│    config = interpreter.interpret(config, spark)            ││  │  • Single config dict per factory (no separate type params)          │  │

│    → Returns PipelineConfig with structured specs          ││  │  • Interpreter produces spec objects (kafka_spec, dataspec_)         │  │

│                                                             ││  │  • Factory pattern for extensibility                                 │  │

│  Step 2: Create Reader                                      ││  │  • Loader orchestrates the entire pipeline                           │  │

│    reader = create_reader(config)                           ││  │  • YAML as single source of truth                                    │  │

│    → Returns JSONCloudFilesReader | StreamingTableReader   ││  └──────────────────────────────────────────────────────────────────────┘  │

│                                                             │└────────────────────────────────────────────────────────────────────────────┘

│  Step 3: Create Transformers (optional)                     │```

│    if config.transformers:                                  │

│      transformer = create_transformers(transformers, config)│## Method Call Sequence

│      → Returns TimeAppendTransformer | TransformerRunner   │

│                                                             │```python

│  Step 4: Create Loader and Execute                          │# 1. Load configuration

│    loader = create_loader(config)                           │config = load_config("pipeline.yml")

│    loader.load(reader, transformer)                         │pipeline = config.get("pipeline", {})

│    → Creates DLT streaming table and flow                   │

└─────────────────────────────────────────────────────────────┘# 2. Process each table

                             │for table in pipeline.get("tables", []):

                             ▼    

┌─────────────────────────────────────────────────────────────┐    # 3. Create interpreter (produces specs from YAML)

│  Loader Execution (DLT)                                     │    interpreter = create_interpreter(table.get("interpreter_config"))

│                                                             │    specs = interpreter.interpret()  # Returns: kafka_spec, dataspec_, etc.

│  AppendLoader:                                              │    

│    1. Create streaming table                                │    # 4. Create reader (extracts data from source)

│    2. Create append flow:                                   │    reader = create_reader(specs)

│       @dlt.append_flow                                      │    

│       def append_flow():                                    │    # 5. Create transformers (data pipeline)

│         df = reader.read()                                  │    transformers = create_transformers(specs)

│         if transformer:                                     │    

│           df = transformer.transform()(df)                  │    # 6. Create loader with config, reader, and transformers

│         return df                                           │    loader = create_loader(specs, reader, transformers)

│                                                             │    

│  MergeLoader:                                               │    # 7. Execute the entire pipeline

│    1. Create streaming table                                │    loader.load()  # Executes @dlt.append def view_table():

│    2. Create view:                                          │                   #     df = reader.read()

│       @dlt.view                                             │                   #     for t in transformers:

│       def view():                                           │                   #         df = t.transform(df)

│         df = reader.read()                                  │                   #     return df

│         if transformer:                                     │```

│           df = transformer.transform()(df)                  │

│         return df                                           │## Usage

│    3. Apply CDC flow:                                       │

│       dlt.create_auto_cdc_flow(                             │1. Define your pipeline configuration in a YAML file

│         source=view,                                        │2. In DAB, just specify the main.py and the yaml file such as chimera.yaml

│         target=table,                                       │3. The framework will parse the YAML, instantiate the appropriate factories, and execute the pipeline

│         keys=primary_keys,                                  │

│         sequence_by=sequence_by                             │This design provides maximum flexibility while maintaining clean separation of concerns and easy extensibility for new data sources, transformations, and loading patterns.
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

```python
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

```python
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

```python
class MyLoader(BaseLoader):
    def __init__(self, config: PipelineConfig):
        self.config = config
    
    def load(self, reader: BaseReader, transformer: BaseTransformer):
        # Your loading logic using DLTLoader utilities
        pass
```

## Design Principles

1. **YAML as Single Source of Truth**: All pipeline configuration in YAML
2. **Factory Pattern**: Extensible component creation through factories
3. **Separation of Concerns**: Each component has a single responsibility
4. **Spec Objects**: Type-safe configuration through dataclasses
5. **DLT Native**: Uses Databricks Delta Live Tables decorators and APIs
6. **Streaming First**: Designed for streaming data pipelines

## Key Features

- **Declarative Configuration**: Define pipelines in YAML without code
- **Modular Design**: Plug-and-play components via factory pattern
- **Multi-Table Support**: Process multiple tables from single YAML
- **CDC Support**: Built-in change data capture with merge loader
- **Auto Loader**: CloudFiles integration for efficient cloud ingestion
- **Schema Evolution**: Automatic schema inference and evolution
- **Transformation Chaining**: Apply multiple transformations in sequence
- **Type Safety**: Structured configuration with dataclasses
