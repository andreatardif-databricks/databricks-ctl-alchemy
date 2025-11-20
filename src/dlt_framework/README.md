# YAML-Based DLT Ingestion Framework

## Overview

This framework provides a YAML-driven approach to building Databricks Delta Live Tables (DLT) ingestion pipelines. The YAML configuration file serves as the single entry point, defining all components necessary to create a complete data pipeline including catalog/schema/table specifications, data sources, transformations, and loading strategies.

## Architecture

The framework is structured around a modular factory pattern with the following core components:

- **main.py**: Entry point that parses the YAML configuration and orchestrates pipeline execution
- **framework.py**: Core orchestration layer containing factory classes for each pipeline component

## Folder Structure

```
dlt-framework/
├── main.py                          # Entry point and orchestration (example runner)
├── framework.py                     # High-level delegators for factories
├── interpreters/                    # Interpreter implementations and factory
│   ├── interpreter_type.py          # canonical interpreter type strings
│   ├── interpreter_factory.py       # create_interpreter(config)
│   ├── base_interpreter.py
│   ├── private_ai_interpreter.py
│   └── schema_interpreter.py
├── readers/                         # Data source readers and factory
│   ├── reader_type.py               # canonical reader type strings
│   ├── reader_factory.py            # create_reader(reader_type, config)
│   ├── base_reader.py
│   ├── kafka_reader.py
│   ├── parquet_reader.py
│   └── delta_reader.py
├── transformers/                    # Transformers and factory
│   ├── transformer_type.py         # canonical transformer type strings
│   ├── transformer_factory.py      # create_transformers(transformer_list, configs)
│   ├── base_transformer.py
│   ├── private_ai_transformer.py
│   └── data_quality_transformer.py
├── loaders/                         # Loaders and factory
│   ├── loader_type.py               # canonical loader type strings
│   ├── loader_factory.py            # create_loader(loader_type, config)
│   ├── base_loader.py
│   ├── delta_loader.py
│   └── dlt_loader.py
├── config/                          # Configuration examples
│   └── example_pipeline.yml
└── README.md
```

## YAML Configuration Example

```yaml
pipeline:
  catalog: my_catalog
  schema: my_schema
  table_template: &table_template
    reader: kafka
    config: default          # looks up pipeline.configs.default
    transformers: [private_ai_transformer, data_quality_transformer]
    loader: dlt_merge
  tables:
    - table: my_table
      pk: [id]                 # primary key(s) to be passed to the loader
      sort_key: abv             # optional sort key
      other_properties:
        kafka:
           topic: abc
      *table_template
```

### Core Components

#### Interpreter Factory
The Interpreter package exposes an abstract `BaseInterpreter` and a factory function `create_interpreter(config)` which returns an interpreter instance based on the provided config. Interpreters normalize and enrich the YAML configuration for downstream components.

- **Private AI Interpreter**: Parses private AI transformer configurations including filter settings, privacy thresholds, and masking rules defined in the YAML
- **Schema Interpreter**: Handles custom schema definitions and data type mappings

 - Function: `create_interpreter(configs: dict)`
 - Input: `configs` (required) — a mapping or ordered structure that contains the transformer definitions and any transformer-specific options. The factory will construct transformers from this single `configs` argument; a separate `transformer_list` is not required.
 - Output: list of `BaseTransformer` instances in the order implied by `configs` (configs must preserve ordering when order matters)
Factory contract:
- Function: `create_interpreter(config)`
- Input: a `config` dict containing all necessary configuration (the Interpreter may create wrapper classes such as `kafka_spec`, `dataspec_`, etc. that encapsulate source-specific settings like broker/topic for Kafka)
- Output: instance of a subclass of `BaseInterpreter` implementing `interpret()`

The Interpreter is responsible for creating structured specification objects (e.g., `kafka_spec` with topic/broker details) from the YAML configuration, which are then consumed by downstream factories.

#### Reader Factory
The Reader package exposes an abstract `BaseReader` and a factory `create_reader(reader_type, config)` which returns a concrete reader instance.

Supported readers include Kafka, Parquet and Delta. The factory accepts several synonyms; for example `"kafka"` and `"kafka_topic"` both map to the Kafka reader.

Factory contract:
- Function: `create_reader(config)`
- Input: a `config` dict containing all necessary configuration including reader type and source-specific settings (e.g., Kafka topic/brokers). The config is typically produced by the Interpreter which creates spec objects like `kafka_spec`.
- Output: instance of a subclass of `BaseReader` implementing `read()`

The factory extracts the reader type from the config and instantiates the appropriate reader class.

Canonical names / synonyms (examples):
- kafka, kafka_topic -> KafkaReader
- parquet, parquet_file -> ParquetReader
- delta, delta_table -> DeltaReader

Readers should return data in a uniform form (for production this will typically be a Spark DataFrame; the minimal stubs return placeholder values).

#### Transformer Factory
  
The Transformer package exposes an abstract `BaseTransformer` and a factory `create_transformers(configs)` which returns an ordered list of transformer instances. Each transformer must subclass `BaseTransformer` and implement `transform(df)`.

Factory contract:
- Function: `create_transformers(configs)`
- Input: a `configs` dict (required) containing all transformer definitions and their configurations. The Interpreter produces this structure with all necessary transformer specs.
- Output: list of `BaseTransformer` instances in the order specified by the config

Canonical names / synonyms (examples):
- private_ai, private_ai_transformer -> PrivateAITransformer
- data_quality, data_quality_transformer -> DataQualityTransformer

Transformers are applied sequentially: the output of one `transform()` is passed to the next.

#### Loader Factory
The Loader package exposes an abstract `BaseLoader` and a factory `create_loader(loader_type, config)` which returns a concrete loader instance. All loader implementations inherit from `BaseLoader` and implement `load(df)`.

Factory contract:
- Function: `create_loader(config)`
- Input: a `config` dict containing all necessary configuration including loader type and load-specific settings (e.g., merge keys, expectations)
- Output: instance of a subclass of `BaseLoader` implementing `load(df)`

Canonical names / synonyms (examples):
- merge, dlt_merge -> DLTLoader (merge/upsert semantics)
- dlt_append, append -> DLTLoader (append semantics)
- delta_kill_fill, kill_fill -> DeltaLoader (replace / kill-and-fill semantics)

Loaders perform the final persistence step. In production these will call the appropriate Delta/DLT APIs; stub implementations return informative messages.

---

## Factory function reference
Use these high-level helpers (they delegate to the package factories):

- `create_interpreter(config)`
  - Input: config dict containing interpreter settings and YAML configuration
  - Output: `BaseInterpreter` instance that produces structured spec objects (e.g., `kafka_spec`, `dataspec_`)

- `create_reader(config)`
  - Input: config dict with reader type and source-specific configuration (produced by Interpreter)
  - Output: `BaseReader` instance

- `create_transformers(configs)`
  - Input: configs dict (required) containing transformer definitions and settings
  - Output: list[BaseTransformer]

- `create_loader(config)`
  - Input: config dict with loader type and load-specific settings
  - Output: `BaseLoader` instance

All concrete implementations must inherit from the corresponding abstract base class and implement the required method (`interpret()`, `read()`, `transform()`, `load()`).

**Note on Interpreter and Spec Classes:**
The Interpreter creates wrapper classes for different data sources. For example, when working with Kafka, the Interpreter produces a `kafka_spec` object containing broker addresses, topics, and schemas. These spec objects are passed through the config to the appropriate factories. This design allows you to define source-specific properties in the YAML under sections like:
```yaml
kafka:
  topic: my_topic
  bootstrap_servers: ["server1:9092"]
```
The Interpreter wraps these into structured spec objects that downstream components consume.



## Execution Flow

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                    YAML-Driven DLT Ingestion Framework                       │
│                                                                              │
│  ┌────────────────┐      ┌──────────────────┐      ┌────────────────┐     │
│  │  Pipeline YAML │      │   Interpreter    │      │   Framework    │     │
│  │   Configuration│─────▶│   Produces Specs │◀─────│   Factories    │     │
│  └────────────────┘      └──────────────────┘      └────────────────┘     │
│                                    │                                         │
│  ┌─────────────────────────────────┼────────────────────────────────────┐  │
│  │                                  ▼                                     │  │
│  │  ┌──────────────────────────────────────────────────────────────┐    │  │
│  │  │              main.py (Pipeline Orchestrator)                 │    │  │
│  │  │  - Loads YAML configuration                                  │    │  │
│  │  │  - Iterates through pipeline.tables                          │    │  │
│  │  └──────────────────────────────────────────────────────────────┘    │  │
│  │                                  │                                     │  │
│  │    ┌─────────────────────────────┼─────────────────────────────┐     │  │
│  │    │                             ▼                              │     │  │
│  │    │  For each table in pipeline.tables:                       │     │  │
│  │    │                                                            │     │  │
│  │    │  ┌────────────────────────────────────────────────┐       │     │  │
│  │    │  │  1. Create Interpreter                         │       │     │  │
│  │    │  │     create_interpreter(config)                 │       │     │  │
│  │    │  │     ├─ Returns: BaseInterpreter                │       │     │  │
│  │    │  │     └─ Produces: kafka_spec, dataspec_, etc.   │       │     │  │
│  │    │  └────────────────────────────────────────────────┘       │     │  │
│  │    │                       │                                    │     │  │
│  │    │  ┌────────────────────▼────────────────────────────┐      │     │  │
│  │    │  │  2. Create Reader (Data Source Connector)       │      │     │  │
│  │    │  │     create_reader(config)                       │      │     │  │
│  │    │  │     ├─ Input: config with type + kafka_spec     │      │     │  │
│  │    │  │     ├─ Factory maps type → Reader class         │      │     │  │
│  │    │  │     └─ Returns: KafkaReader / ParquetReader /   │      │     │  │
│  │    │  │                 DeltaReader                     │      │     │  │
│  │    │  │                                                  │      │     │  │
│  │    │  │     reader.read()                               │      │     │  │
│  │    │  │     └─ Returns: DataFrame (Spark)               │      │     │  │
│  │    │  └─────────────────────────────────────────────────┘      │     │  │
│  │    │                       │                                    │     │  │
│  │    │  ┌────────────────────▼────────────────────────────┐      │     │  │
│  │    │  │  3. Create Transformers (Pipeline)              │      │     │  │
│  │    │  │     create_transformers(configs)                │      │     │  │
│  │    │  │     ├─ Input: configs dict with transformer     │      │     │  │
│  │    │  │     │   definitions from Interpreter            │      │     │  │
│  │    │  │     └─ Returns: List[BaseTransformer]           │      │     │  │
│  │    │  │         • PrivateAITransformer                  │      │     │  │
│  │    │  │         • DataQualityTransformer                │      │     │  │
│  │    │  │         • [Custom transformers...]              │      │     │  │
│  │    │  │                                                  │      │     │  │
│  │    │  │     For each transformer:                       │      │     │  │
│  │    │  │       df = transformer.transform(df)            │      │     │  │
│  │    │  │       └─ Returns: Transformed DataFrame         │      │     │  │
│  │    │  └─────────────────────────────────────────────────┘      │     │  │
│  │    │                       │                                    │     │  │
│  │    │  ┌────────────────────▼────────────────────────────┐      │     │  │
│  │    │  │  4. Create Loader (Persistence Layer)           │      │     │  │
│  │    │  │     create_loader(config)                       │      │     │  │
│  │    │  │     ├─ Input: config with type + merge_keys +   │      │     │  │
│  │    │  │     │   sort_key + expectations                 │      │     │  │
│  │    │  │     └─ Returns: DLTLoader / DeltaLoader         │      │     │  │
│  │    │  │                                                  │      │     │  │
│  │    │  │     loader.load(df)                             │      │     │  │
│  │    │  │     ├─ Merge on pk (primary keys)               │      │     │  │
│  │    │  │     ├─ Apply sort_key for ordering              │      │     │  │
│  │    │  │     └─ Write to Delta/DLT table                 │      │     │  │
│  │    │  └─────────────────────────────────────────────────┘      │     │  │
│  │    │                                                            │     │  │
│  │    └────────────────────────────────────────────────────────────┘     │  │
│  │                                                                        │  │
│  │  Key Design Principles:                                               │  │
│  │  • Single config dict per factory (no separate type params)           │  │
│  │  • Interpreter produces spec objects (kafka_spec, dataspec_)          │  │
│  │  • Factory pattern for extensibility                                  │  │
│  │  • Sequential transformer pipeline                                    │  │
│  │  • YAML as single source of truth                                     │  │
│  └───────────────────────────────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────────────────────┘
```

## Method Call Sequence

```python
# 1. Load configuration
config = load_config("pipeline.yml")
pipeline = config.get("pipeline", {})

# 2. Process each table
for table in pipeline.get("tables", []):
    
    # 3. Create interpreter (produces specs from YAML)
    interpreter = create_interpreter(table.get("interpreter_config"))
    specs = interpreter.interpret()  # Returns: kafka_spec, dataspec_, etc.
    
    # 4. Create reader (extracts data from source)
    reader_config = {
        "type": table.get("reader"),      # e.g., "kafka"
        "spec": specs.kafka_spec           # Interpreter-produced spec
    }
    reader = create_reader(reader_config)
    df = reader.read()                     # Returns: Spark DataFrame
    
    # 5. Create and apply transformers (data pipeline)
    transformer_configs = specs.transformer_configs
    transformers = create_transformers(transformer_configs)
    for transformer in transformers:
        df = transformer.transform(df)     # Sequential transformation
    
    # 6. Create loader and persist (write to target)
    loader_config = {
        "type": table.get("loader"),       # e.g., "dlt_merge"
        "merge_keys": table.get("pk"),     # Primary key columns
        "sort_key": table.get("sort_key")  # Optional sort column
    }
    loader = create_loader(loader_config)
    loader.load(df)                        # Writes to Delta/DLT table
```

## Usage

1. Define your pipeline configuration in a YAML file
2. In DAB, just specify the main.py and the yaml file such as chimera.yaml
3. The framework will parse the YAML, instantiate the appropriate factories, and execute the pipeline

This design provides maximum flexibility while maintaining clean separation of concerns and easy extensibility for new data sources, transformations, and loading patterns.