# Pipeline Framework Architecture: End-to-End Flow

## Document Purpose
This document provides a detailed mental model of how the pipeline framework processes data from source to destination. We trace a complete example: reading JSON files from S3 (Bronze layer) and writing to a Silver table with CDC merge operations.

---

## Use Case: S3 → Bronze → Silver

**Scenario:**
1. **Bronze Layer**: Read JSON files from S3 bucket, append to Bronze table
2. **Silver Layer**: Read from Bronze table, transform, merge/upsert to Silver table with CDC

---

## Architecture Overview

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

## Complete Flow: Bronze Layer (S3 → Bronze Table)

### **1. Configuration File: bronze.yml**

**Purpose:** This YAML file serves as the declarative blueprint for the Bronze layer pipeline, specifying that we want to read JSON files from S3 and append them to a Bronze table. It acts as the single source of truth for what data to ingest and how to process it.

**Location:** `src/pipeline_framework/pipelines/chimera/bronze.yml`

**Configuration:**
- `reader: json` - Use JSON reader
- `loader: append` - Use append loader
- `interpreter: default` - Use default config builder
- `table: callers` - Table name
- `source_path: s3://redpanda-ingest-raw/public/callers` - S3 path

**Key Points:**
- YAML anchors (`&table_template`, `<<: *table_template`) allow config reuse
- `catalog` and `schema` are typically set via Databricks Asset Bundle (DAB)
- Each table inherits settings from `table_template`

---

### **2. Databricks Asset Bundle Configuration**

**Purpose:** The DAB configuration bridges the gap between environment-agnostic YAML definitions and environment-specific deployments by injecting catalog and schema names based on the target environment (dev, staging, prod). This allows the same pipeline code to deploy seamlessly across different environments without hardcoding values.

**Location:** `databricks.yml` or resource files

**Configuration:**
- Pipeline name: `chimera_bronze_pipeline`
- Catalog: injected as `${bundle.target}.bronze` (e.g., `ctl_dev_bronze`)
- Schema: injected as `${bundle.target}.chimeradb` (e.g., `ctl_dev_bronze.chimeradb`)
- Notebook path: `src/pipeline_framework/pipeline_entry.py`
- Config path: `/Workspace/.../pipelines/chimera/bronze.yml`

**Purpose:**
- DAB injects environment-specific values (`catalog`, `schema`)
- Sets `config_path` in Spark configuration
- Deploys notebook to Databricks workspace

---

### **3. Entry Point: pipeline_entry.py**

**Purpose:** This is where pipeline execution begins - it loads the YAML configuration, splits multi-table definitions into individual processing contexts, and kicks off a separate coordinator for each table. Think of it as the main() function that bootstraps the entire framework.

**Location:** `src/pipeline_framework/pipeline_entry.py`

**Module:** Entry point

#### **3.1 Main Execution**

**Method:** `if __name__ == "__main__"`

**Flow:**
- Gets `spark` session from Databricks environment
- Retrieves `config_path` from Spark configuration (set by DAB)
- Calls `main(config_path, spark)`

#### **3.2 Load YAML Config**

**Method:** `load_yaml_config(config_path)`

**Returns:** Dictionary containing parsed YAML with `pipeline` key, tables list, and table configurations

#### **3.3 Create Table Configs**

**Method:** `create_table_configs(config)`

**Purpose:** Split multi-table YAML into individual table configs

**Process:**
- Extracts `pipeline` section and `tables` list
- For each table, creates isolated config with catalog/schema from pipeline level
- Each table gets its own pipeline execution context

**Why split?**
- Each table gets independent processing
- Failures isolated to individual tables
- Easier parallelization by DLT

#### **3.4 Execute Pipelines**

**Method:** `main(config_path, spark)`

**Flow:**
- Loads YAML config
- Creates table configs (one per table)
- For each table config:
  - Creates `StreamingPipelineCoordinator` instance
  - Calls `coordinator.run()` ← Orchestration starts here

---

### **4. Orchestration: pipeline_coordinator.py**

**Purpose:** The coordinator acts as the assembly line manager, orchestrating the creation of all pipeline components in the correct sequence and wiring them together. It follows the factory pattern to build config → reader → transformer → loader, then executes the final registration with DLT.

**Location:** `src/pipeline_framework/pipeline_coordinator.py`

**Module:** Coordinator

**Class:** `StreamingPipelineCoordinator`

**Method:** `run()`

**Orchestration Steps:**

1. **Build configuration**
   - Calls `create_config_builder(self.config)` from `config/interpreter_factory.py`
   - Calls `config_builder.build_config(self.config, self.spark)`
   - Returns `PipelineConfig` object

2. **Create reader**
   - Calls `create_reader(pipeline_config)` from `reader/reader_factory.py`
   - Returns reader instance (e.g., `JSONCloudFilesReader`)

3. **Create transformer pipeline**
   - Calls `create_transformer_pipeline(pipeline_config.transformers, pipeline_config)` from `transformer/transformer_factory.py`
   - Returns transformer instance or `None`

4. **Create loader**
   - Calls `create_pipeline_loader(pipeline_config)` from `loader/loader_factory.py`
   - Returns loader instance (e.g., `AppendLoader`)

5. **Execute**
   - Calls `loader.build_and_register(reader, transformer)`
   - Registers all pipeline definitions with DLT

---

### **5. Config Module: Parse and Structure**

**Purpose:** The config module transforms raw YAML dictionaries into strongly-typed, validated Python objects that the rest of the framework can safely consume. It also creates source-specific specs (like JSONSpec or KafkaSpec) based on the reader type, ensuring each reader gets exactly the configuration it needs.

**Location:** `src/pipeline_framework/config/`

#### **5.1 Create Config Builder**

**File:** `config/interpreter_factory.py`

**Method:** `create_config_builder(config)`

**Process:**
- Extracts `interpreter` field from config (defaults to `'default'`)
- Maps to builder class: `'default'` → `YAMLConfigBuilder`
- Returns builder instance

#### **5.2 Build Config**

**File:** `config/interpreters/default_interpreter.py`

**Class:** `YAMLConfigBuilder`

**Method:** `build_config(config, spark)`

**Process:**
- Extracts `pipeline` section
- Extracts `table` config
- Gets `catalog` and `schema` from pipeline level
- Calls `PipelineConfig.from_dict(table_config, catalog, schema, spark)`

#### **5.3 PipelineConfig.from_dict()**

**File:** `config/pipeline_config.py`

**Class:** `PipelineConfig` (dataclass)

**Method:** `from_dict(config, catalog, schema, spark)`

**Process:**
- Extracts reader type from config
- Extracts `otherproperties` section
- Creates source-specific specs:
  - If `reader == 'json'`: creates `JSONSpec` from `otherproperties['json']`
  - If `reader == 'kafka'`: creates `KafkaSpec` from `otherproperties['kafka']`
- Returns `PipelineConfig` instance with all fields populated

**Result:** Structured `PipelineConfig` object containing:
- `catalog='ctl_dev_bronze'`
- `schema='chimeradb'`
- `table='callers'`
- `reader='json'`
- `loader='append'`
- `source_path='s3://redpanda-ingest-raw/public/callers'`
- `json_spec=JSONSpec(options={})`
- `kafka_spec=None`
- `transformers=[]`
- `primary_keys=[]`
- `spark=<SparkSession>`

---

### **6. Reader Module: Read Data**

**Purpose:** Readers are the data source connectors - they know how to communicate with specific systems (S3, streaming tables, Kafka) and return streaming DataFrames. The JSONCloudFilesReader, for example, configures Databricks Auto Loader to efficiently ingest JSON files from S3 with automatic schema evolution.

**Location:** `src/pipeline_framework/reader/`

#### **6.1 Create Reader**

**File:** `reader/reader_factory.py`

**Method:** `create_reader(config)`

**Process:**
- Extracts `reader` type from `PipelineConfig`
- Maps to reader class: `'json'` → `JSONCloudFilesReader`
- Returns reader instance

#### **6.2 JSON CloudFiles Reader**

**File:** `reader/readers/json_cloudfiles_reader.py`

**Class:** `JSONCloudFilesReader`

**Constructor:**
- Stores `PipelineConfig`
- Extracts `source_path` (S3 path)
- Extracts `options` from `json_spec` if available

**Method:** `read()`

**Process:**
- Gets Spark session
- Configures `spark.readStream.format("cloudFiles")`
- Sets format to JSON
- Applies schema strategy:
  - If `table_schema` provided: uses explicit schema
  - Otherwise: enables schema inference and evolution
- Adds any additional options from `json_spec`
- Calls `load(source_path)`
- Returns streaming DataFrame

**Key Points:**
- Uses Databricks Auto Loader (`cloudFiles` format)
- Automatically handles schema inference and evolution
- Returns streaming DataFrame (not static)
- Not yet executed - just defines the read operation

---

### **7. Transformer Module: Transform Data**

**Purpose:** Transformers modify DataFrames as they flow through the pipeline - adding audit columns, cleaning data, or applying business logic. For the Bronze layer, no transformations are needed since we're storing raw data as-is.

**Location:** `src/pipeline_framework/transformer/`

#### **7.1 Create Transformer Pipeline**

**File:** `transformer/transformer_factory.py`

**Method:** `create_transformer_pipeline(transformer_list, config)`

**Process:**
- If `transformer_list` is empty: returns `None`
- Maps transformer names to classes (e.g., `'time_append'` → `TimeAppendTransformer`)
- Creates instances of each transformer
- If single transformer: returns that transformer
- If multiple: wraps in `TransformerPipeline` for chaining

**For Bronze:** Returns `None` (no transformations)

---

### **8. Loader Module: Register Pipeline Definitions**

**Purpose:** Loaders are responsible for registering table and flow definitions with DLT - they don't move data themselves but tell DLT how the data should flow. The AppendLoader registers a simple streaming table with an append-only flow, while MergeLoader sets up more complex CDC flows for merge operations.

**Location:** `src/pipeline_framework/loader/`

#### **8.1 Create Loader**

**File:** `loader/loader_factory.py`

**Method:** `create_pipeline_loader(config)`

**Process:**
- Extracts `loader` type from `PipelineConfig`
- Maps to loader class: `'append'` → `AppendLoader`, `'merge'` → `MergeLoader`
- Returns loader instance

#### **8.2 Append Loader**

**File:** `loader/loaders/append_loader.py`

**Class:** `AppendLoader`

**Method:** `build_and_register(reader, transformer)`

**Process:**
1. Calls `StreamingTableBuilder.register_streaming_table(config)`
2. Calls `StreamingTableBuilder.build_append_flow(config, reader, transformer)`

#### **8.3 Register Streaming Table**

**File:** `loader/streaming_table_builder.py`

**Method:** `register_streaming_table(config)` (classmethod)

**Process:**
- Constructs full table name: `{catalog}.{schema}.{table}` 
  - Result: `"ctl_dev_bronze.chimeradb.callers"`
- Extracts `table_properties` from config
- Calls DLT: `dp.create_streaming_table(name, table_properties)`

**What happens:**
- Registers table definition with DLT (doesn't create table yet)
- DLT will create table when pipeline runs

#### **8.4 Build Append Flow**

**File:** `loader/streaming_table_builder.py`

**Method:** `build_append_flow(config, reader, transformer)` (classmethod)

**Process:**
- Constructs target table name
- Defines function decorated with `@dp.append_flow`:
  - Calls `reader.read()` to get DataFrame
  - If transformer exists: applies `transformer.transform()`
  - Returns transformed DataFrame
- Flow name: `{target_table}_append_flow`

**What happens:**
- `@dp.append_flow` decorator registers data flow with DLT
- Function defines HOW to get data (reader + transformer)
- DLT will execute this when pipeline runs
- Data appended to target table continuously

---

### **Bronze Layer Summary**

**What was registered:**
1. Streaming table: `ctl_dev_bronze.chimeradb.callers`
2. Append flow: Reads S3 → Writes to table

**Execution flow:**
```
YAML → Entry Point → Coordinator → Config → Reader → Loader → DLT Registration
```

**Result:**
- No data moved yet
- Pipeline definitions registered with DLT
- When DLT executes: S3 files → Auto Loader → Bronze table (append-only)

---

## Complete Flow: Silver Layer (Bronze → Silver Table)

### **1. Configuration File: silver.yml**

**Purpose:** The Silver layer YAML defines a more sophisticated pipeline that reads from Bronze tables, applies transformations, and uses CDC merge logic to maintain a clean, deduplicated view of the data. This is where we transition from raw ingestion to curated, analytics-ready datasets.

**Location:** `src/pipeline_framework/pipelines/chimera/silver.yml`

**Configuration:**
- `reader: streaming_table` - Read from Bronze streaming table
- `transformers: [time_append]` - Add timestamp column
- `loader: merge` - Use CDC merge
- `table: callers`
- `source_path: ctl_dev_bronze.chimeradb.callers` - Bronze table
- `primary_keys: [id]` - For CDC deduplication
- `sequence_by: [enqueue_time]` - For CDC ordering

**Key Differences from Bronze:**
- `reader: streaming_table` - reads from existing table (not S3)
- `transformers: [time_append]` - adds `dbx_load_ts` column
- `loader: merge` - uses CDC for upserts (not append)
- `primary_keys` and `sequence_by` - required for CDC

---

### **2-4. Entry Point → Coordinator → Config**

**Purpose:** The Silver layer follows the exact same bootstrapping and orchestration flow as Bronze - the framework doesn't care whether you're reading from S3 or a table, it just follows the configuration. The key difference is in what gets configured: streaming_table reader instead of JSON, merge loader instead of append, and transformers are now active.

**Flow:**
1. `pipeline_entry.py`: Load YAML → Split tables → Create coordinator
2. `pipeline_coordinator.py`: Orchestrate factories
3. Config module: Parse YAML → Build `PipelineConfig`

**Result - PipelineConfig contains:**
- `catalog='ctl_dev_silver'`
- `schema='chimeradb'`
- `table='callers'`
- `reader='streaming_table'`
- `loader='merge'`
- `source_path='ctl_dev_bronze.chimeradb.callers'`
- `transformers=['time_append']`
- `primary_keys=['id']`
- `sequence_by=['enqueue_time']`
- `json_spec=None`
- `kafka_spec=None`

---

### **5. Reader: StreamingTableReader**

**Purpose:** This reader connects to an existing DLT streaming table (our Bronze table) and creates a streaming DataFrame from it. It's simpler than the JSON reader since there's no schema inference needed - the table already has a defined schema.

**File:** `reader/readers/streaming_table_reader.py`

**Class:** `StreamingTableReader`

**Constructor:**
- Stores `PipelineConfig`
- Extracts `source_path`: `'ctl_dev_bronze.chimeradb.callers'`

**Method:** `read()`

**Process:**
- Calls `spark.readStream.table(source_path)`
- Returns streaming DataFrame

**Key Points:**
- Uses `readStream.table()` instead of `readStream.format()`
- Reads from Bronze layer table
- Returns streaming DataFrame

---

### **6. Transformer: TimeAppendTransformer**

**Purpose:** Now transformers come into play - the TimeAppendTransformer adds a `dbx_load_ts` timestamp column to track when each record was processed into Silver. This audit column is crucial for troubleshooting data pipeline issues and understanding data freshness.

**File:** `transformer/transformer_factory.py`

**Method:** `create_transformer_pipeline(transformer_list, config)`

**Process:**
- Maps `'time_append'` → `TimeAppendTransformer` class
- Creates instance
- Returns single transformer (not pipeline, since only one transformer)

**File:** `transformer/transformers/time_append_transformer.py`

**Class:** `TimeAppendTransformer`

**Method:** `_transform(df)`

**Process:**
- Adds `dbx_load_ts` column using `F.current_timestamp()`
- Returns transformed DataFrame

**Result:**
- Adds `dbx_load_ts` column with current timestamp
- Useful for tracking when data entered Silver layer

---

### **7. Loader: MergeLoader**

**Purpose:** The MergeLoader orchestrates a three-step CDC flow: it registers the target Silver table, creates an intermediate view with transformed data, and sets up a CDC flow that intelligently merges changes based on primary keys and sequence columns. This ensures the Silver table always reflects the latest state of each record without duplicates.

**File:** `loader/loaders/merge_loader.py`

**Class:** `MergeLoader`

**Method:** `build_and_register(reader, transformer)`

**Process:**

1. **Construct view name**
   - Pattern: `{table}_view`
   - Full name: `{catalog}_{schema}_{table}_view` (sanitized)
   - Result: `"ctl_dev_silver_chimeradb_callers_view"`

2. **Register streaming table**
   - Calls `StreamingTableBuilder.register_streaming_table(config)`
   - Creates target Silver table

3. **Register view**
   - Calls `StreamingTableBuilder.register_view(config, reader, transformer, view_name)`
   - View contains: Bronze data + transformations

4. **Register CDC flow**
   - Calls `StreamingTableBuilder.register_cdc_flow(target, source, keys, sequence_by)`
   - Target: `"ctl_dev_silver.chimeradb.callers"`
   - Source: view name
   - Keys: `['id']`
   - Sequence by: `['enqueue_time']`

#### **7.1 Register Streaming Table**

Same as Bronze - creates target Silver table definition.

#### **7.2 Register View**

**File:** `loader/streaming_table_builder.py`

**Method:** `register_view(config, reader, transformer, view_name)` (classmethod)

**Process:**
- Defines function decorated with `@dp.view(name=view_name)`
- Function:
  - Calls `reader.read()` to get Bronze data
  - If transformer exists: applies `transformer.transform()`
  - Returns transformed DataFrame

**Purpose:**
- View is intermediate step: Bronze → View → Silver
- View has transformed data (with `dbx_load_ts`)
- CDC flow reads from this view

#### **7.3 Register CDC Flow**

**File:** `loader/streaming_table_builder.py`

**Method:** `register_cdc_flow(target, source, keys, sequence_by)` (classmethod)

**Process:**
- Builds sequence column from `sequence_by` list
  - Single column: uses `col(sequence_by[0])`
  - Multiple columns: uses `struct(*[col(c) for c in sequence_by])`
- Calls DLT: `dp.create_auto_cdc_flow(flow_name, target, source, keys, sequence_by)`

**What CDC does:**
- `keys` - determines uniqueness (primary key)
- `sequence_by` - determines order (latest record wins)
- Automatically handles INSERT, UPDATE, DELETE operations
- Deduplicates based on keys
- Orders changes by sequence column

---

### **Silver Layer Summary**

**What was registered:**
1. Streaming table: `ctl_dev_silver.chimeradb.callers`
2. View: `ctl_dev_silver_chimeradb_callers_view` (Bronze data + transformations)
3. CDC flow: View → Silver table (merge/upsert)

**Execution flow:**
```
Bronze Table → StreamingTableReader → TimeAppendTransformer → View → CDC → Silver Table
```

**Result:**
- Pipeline definitions registered
- When DLT executes:
  - Reads from Bronze table
  - Adds `dbx_load_ts` column
  - Applies CDC merge logic
  - Latest records by `enqueue_time` merged into Silver table

---

## Module Summary

### **Modules and Their Responsibilities**

| Module | Files | Purpose | Input | Output |
|--------|-------|---------|-------|--------|
| **Entry** | `pipeline_entry.py` | Load YAML, split tables | YAML path | Table configs |
| **Coordinator** | `pipeline_coordinator.py` | Orchestrate factories | Table config | Executes pipeline |
| **Config** | `base_interpreter.py`<br>`interpreter_factory.py`<br>`interpreters/default_interpreter.py`<br>`pipeline_config.py`<br>`specs/*.py` | Parse YAML → PipelineConfig | YAML dict | PipelineConfig object |
| **Reader** | `base_reader.py`<br>`reader_factory.py`<br>`readers/*.py` | Connect to sources, read data | PipelineConfig | Streaming DataFrame |
| **Transformer** | `base_transformer.py`<br>`transformer_factory.py`<br>`transformer_pipeline.py`<br>`transformers/*.py` | Transform DataFrames | PipelineConfig, DataFrame | Transformed DataFrame |
| **Loader** | `base_loader.py`<br>`loader_factory.py`<br>`streaming_table_builder.py`<br>`loaders/*.py` | Register DLT definitions | PipelineConfig, Reader, Transformer | DLT registrations |

---

## Key Design Patterns

### **1. Factory Pattern**
Every module uses factories:
- `create_config_builder()` → Config builders
- `create_reader()` → Readers
- `create_transformer_pipeline()` → Transformers
- `create_pipeline_loader()` → Loaders

### **2. Strategy Pattern**
Different implementations for different sources:
- JSONCloudFilesReader vs StreamingTableReader
- AppendLoader vs MergeLoader
- TimeAppendTransformer vs (future) DecryptTransformer

### **3. Builder Pattern**
StreamingTableBuilder provides utilities:
- `register_streaming_table()`
- `register_view()`
- `register_cdc_flow()`
- `build_append_flow()`

### **4. Separation of Concerns**
- **Config:** Parse configuration
- **Reader:** Read data
- **Transformer:** Transform data
- **Loader:** Register pipeline definitions

---

## Critical Concepts

### **Registration vs Execution**

**Framework does NOT execute data operations!**

**What framework does:**
- ✅ Registers table definitions
- ✅ Registers data flows
- ✅ Defines transformations
- ❌ Does NOT read/write data

**DLT executes:**
- Analyzes dependencies
- Parallelizes independent tables
- Executes streaming reads
- Applies transformations
- Writes to tables

### **Streaming vs Batch**

All operations are **streaming**:
- `spark.readStream` (not `spark.read`)
- Continuous micro-batches
- Exactly-once processing
- Checkpoint-based recovery

### **Specs vs Config**

- **PipelineConfig:** General pipeline settings (table, catalog, schema, reader type, etc.)
- **Specs (JSONSpec, KafkaSpec):** Source-specific configuration details
- Specs are created based on reader type
- Specs are accessed by readers when executing

---

## Next Steps: Simplification

This document reveals complexity in the **Config module**:
- 4 files to parse YAML
- "Interpreter" vs "ConfigBuilder" naming confusion
- Factory with single implementation

**Proposed refactor:** Consolidate config parsing into `PipelineConfig.from_yaml()` method.

---

## Questions for Discussion

1. Should specs be unified into single `source_spec` field?
2. Can config module be simplified to eliminate interpreter abstraction?
3. Should readers access `config.source_spec` instead of `config.json_spec`?
4. Is the view registration necessary for merge operations?

---

**Document Version:** 1.0  
**Last Updated:** November 26, 2025  
**Branch:** refactor-pipeline-config
