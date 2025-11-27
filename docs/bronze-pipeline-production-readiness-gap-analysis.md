# Bronze Pipeline Production Readiness - Gap Analysis


---

## Executive Summary

**Bronze Layer Focus:** This analysis focuses specifically on the **raw data ingestion layer** (S3 → Bronze tables). At this layer, data should remain largely **unchanged from source**, with minimal transformations. The primary requirement is **VRD (Voluntary Data Removal)** to filter out data before it enters the system.

Alchemy's bronze pipeline framework has excellent **modularity and extensibility** through its YAML-driven factory pattern. For Bronze layer specifically, the gaps are much narrower than initially assessed.

### Key Findings - Bronze Layer Only

| Category | Alchemy Status | Wakanda Status | Priority for Bronze | Needs Implementation |
|----------|----------------|----------------|----------|----------------------|
| **Multi-Table Configuration** | Processes 1 table per pipeline | Processes 100+ tables per job | 🔴 **CRITICAL** | ✅ **YES** |
| **Table Metadata Management** | Embedded in YAML | Centralized data assets config | 🔴 **CRITICAL** | ✅ **YES** |
| **Table Categorization** | DLT auto-optimization | Small/big table manual optimization | 🟢 **LOW** | ❌ **NO** - DLT handles automatically |
| **Parallel Processing** | DLT DAG-based | Manual ThreadPoolExecutor | 🟢 **LOW** | ❌ **NO** - DLT handles automatically |
| **VRD (Voluntary Data Removal)** | Not implemented | VrdRedactionTransformationStrategy | 🔴 **CRITICAL** | ✅ **YES** |
| **Operational Monitoring** | None | Deep Datadog integration with metrics | 🔴 **CRITICAL** | ✅ **YES** |
| **Error Handling** | Basic DLT retry | Comprehensive exception handling + alerting | 🟡 **HIGH** | ✅ **YES** |
| **Table Categorization & Parallelization** | DLT handles automatically | Manual ThreadPoolExecutor control | 🟢 **MEDIUM** | ❌ **NO** - DLT sufficient |
| **Schema Evolution Control** | Auto Loader + DLT built-in | Explicit control per write | 🟢 **MEDIUM** | ❌ **NO** - Current approach good |

**Out of Scope for Bronze Layer:**
- ❌ Decryption (happens in Silver layer)
- ❌ PII Scrubbing (happens in Silver layer)
- ❌ Type Casting (happens in Silver layer)
- ❌ Field Redaction (happens in Silver layer)
- ❌ Phone Trimming (happens in Silver layer)

---

## 1. CRITICAL GAPS - Production Blockers (Bronze Layer Only)

### 1.0 Multi-Table Configuration & Orchestration (🔴 CRITICAL)

**The Core Problem:** Alchemy's current Bronze pipeline is designed to process **one table at a time**, requiring separate pipeline runs for each table. Wakanda processes **100+ tables in a single job** with intelligent categorization and parallelization.

#### Current State - Alchemy

```yaml
# bronze.yml - Only handles ONE table
pipeline:
  tables:
    - table: callers
      source_path: s3://redpanda-ingest-raw/public/callers
      reader: json
      loader: append
```

**Limitations:**
- ❌ Need separate DLT pipeline for each table
- ❌ No bulk table onboarding
- ❌ No centralized table metadata
- ❌ Can't categorize tables by size/complexity
- ❌ Manual configuration duplication

#### Production Standard - Wakanda

**1. Centralized Job Configuration** (Environment-level)
```yaml
# configs/jobs-configuration/ctl-dev/ctl-dev-jobs-configs.yaml
platform_db_tables: &platform_db_tables 
  [action_item, actor, conversation, message, user, ...]  # 100+ tables

platform_db_big_tables: &platform_db_big_tables 
  [message, search_term, reporting_log_value, ...]  # Tables needing special handling

platform_db_incremental_tables: &platform_db_incremental_tables 
  [actor, conversation, message, user, ...]  # Tables with incremental load

stages:
  raw_to_landing:
    spark_jobs:
      full_load_job:
        app_name: full_load_job
        job_input:
          tables_for_processing: *platform_db_tables
          big_tables_for_processing: *platform_db_big_tables
          incremental_tables_for_processing: *platform_db_incremental_tables
          parallelism_small_tables: 10  # Process 10 small tables concurrently
          parallelism_big_tables: 2     # Process 2 big tables concurrently
          data_assets_config: "../data-assets/ctl-dev/ctl-dev-platform-db.yaml"
```

**2. Centralized Table Metadata** (Data Assets Config)
```yaml
# configs/data-assets/ctl-dev/ctl-dev-platform-db.yaml
actor:
  identity: [id]
  decrypt: [address, city]
  trim_phone_number: [address]
  md5_check_sum: [address, city, state]

message:
  identity: [id]
  scrubbing: [body, supervisor_notes]
  vrd_filter:
    - user_id: "F.col('user_id').isin(vrd_user_ids)"

conversation:
  identity: [id]
  decrypt: [supervisor_notes]
  scrubbing: [supervisor_notes]
```

**3. Table Categorization Logic**
```python
# Wakanda categorizes tables by size for optimized processing
table_categories = {
    'small_tables': {
        'tables_for_processing': list(
            set(job_input["tables_for_processing"])
            .difference(set(job_input["big_tables_for_processing"]))
        ),
        'max_workers': job_input["parallelism_small_tables"]  # 10 workers
    },
    'big_tables': {
        'tables_for_processing': list(
            set(job_input["tables_for_processing"])
            .intersection(set(job_input["big_tables_for_processing"]))
        ),
        'max_workers': job_input["parallelism_big_tables"]  # 2 workers
    }
}

# Process each category with appropriate parallelization
for category in table_categories.keys():
    with ThreadPoolExecutor(max_workers=table_categories[category]['max_workers']) as executor:
        futures = []
        for table_name in table_categories[category]['tables_for_processing']:
            pk_columns = data_asset_util.get_identity_columns(table_name)
            incremental = table_name in incremental_tables_for_processing
            
            future = executor.submit(
                self._create_table,
                schema, table_name, job_input, labels,
                monitoring_system, transformation_strategies,
                incremental, pk_columns
            )
            futures.append(future)
        
        # Wait for all tables in category to complete
        for future in futures:
            future.result()
```

**Why This Matters:**
- **Scale:** Onboard 100+ tables without creating 100 pipelines
- **Efficiency:** Process small tables in parallel, big tables sequentially
- **Maintainability:** Central configuration for all tables
- **DRY Principle:** Table metadata defined once, used everywhere
- **Operations:** Single job to monitor instead of 100+ jobs

#### Proposed Solution for Alchemy

**Architecture:**
```
┌─────────────────────────────────────────────────────────────┐
│           Multi-Table Bronze Pipeline Architecture          │
└─────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────┐
│  1. Job Configuration (Environment-level)                   │
│     environments/dev.yml                                    │
│     • List of tables to process                             │
│     • Table categorization (small/big)                      │
│     • Parallelization settings                              │
│     • Environment-specific configs                          │
└─────────────────────────────────────────────────────────────┘
                             │
                             ▼
┌─────────────────────────────────────────────────────────────┐
│  2. Table Metadata Registry (Centralized)                   │
│     config/table_metadata/chimera_tables.yaml               │
│     • Primary keys                                          │
│     • VRD filters                                           │
│     • Table-specific transformations                        │
│     • Incremental load settings                             │
└─────────────────────────────────────────────────────────────┘
                             │
                             ▼
┌─────────────────────────────────────────────────────────────┐
│  3. Multi-Table Coordinator                                 │
│     pipeline_entry.py (Enhanced)                            │
│     • Load job config + table metadata                      │
│     • Create DLT table definitions for ALL tables           │
│     • DLT handles parallelization automatically             │
└─────────────────────────────────────────────────────────────┘
```

**Implementation:**

**Step 1: Create Table Metadata Registry**
```yaml
# src/pipeline_framework/config/table_metadata/chimera_bronze_tables.yaml
tables:
  callers:
    identity: [id]
    source_path: s3://redpanda-ingest-raw/public/callers
    reader: json
    loader: append
    vrd_filters:
      - caller_id: "F.col('caller_id').isin(vrd_caller_ids)"
  
  actors:
    identity: [id]
    source_path: s3://redpanda-ingest-raw/public/actors
    reader: json
    loader: append
    vrd_filters:
      - actor_id: "F.col('actor_id').isin(vrd_actor_ids)"
  
  conversations:
    identity: [id]
    source_path: s3://redpanda-ingest-raw/public/conversations
    reader: json
    loader: append
  
  messages:
    identity: [id]
    source_path: s3://redpanda-ingest-raw/public/messages
    reader: json
    loader: append
```

**Step 2: Create Job Configuration**
```yaml
# environments/dev_bronze_job.yml
job:
  name: chimera_bronze_ingestion
  catalog: ctl_dev_bronze
  schema: chimeradb
  
  # Table selection
  tables_to_process:
    - callers
    - actors
    - conversations
    - messages
    # ... add all tables here
  
  # Table metadata source
  table_metadata_config: "config/table_metadata/chimera_bronze_tables.yaml"
  
  # Common settings for all tables
  default_transformers:
    - time_append
    - vrd_filter
  
  # Monitoring
  monitoring:
    datadog_secret_arn: "arn:aws:secretsmanager:..."
    labels:
      pipeline: "chimera-bronze"
      environment: "dev"
```

**Step 3: Enhance Pipeline Entry for Multi-Table**
```python
# pipeline_entry.py (enhanced)
import yaml
from typing import Dict, List
from pipeline_coordinator import StreamingPipelineCoordinator
from config.table_metadata_loader import TableMetadataLoader

def load_job_config(config_path: str) -> dict:
    """Load job-level configuration"""
    with open(config_path, 'r') as f:
        return yaml.safe_load(f)

def load_table_metadata(metadata_path: str) -> dict:
    """Load centralized table metadata"""
    with open(metadata_path, 'r') as f:
        return yaml.safe_load(f)

def create_table_configs(
    job_config: dict,
    table_metadata: dict
) -> List[dict]:
    """
    Create individual table configs by combining:
    1. Job-level config (catalog, schema, monitoring)
    2. Table-specific metadata (identity, vrd_filters, etc.)
    """
    tables_to_process = job_config['job']['tables_to_process']
    big_tables = set(job_config['job'].get('big_tables', []))
    
    table_configs = []
    for table_name in tables_to_process:
        # Get table-specific metadata
        table_meta = table_metadata['tables'][table_name]
        
        # Merge job config + table metadata
        table_config = {
            'table': table_name,
            'catalog': job_config['job']['catalog'],
            'schema': job_config['job']['schema'],
            'source_path': table_meta['source_path'],
            'reader': table_meta['reader'],
            'loader': table_meta['loader'],
            'transformers': job_config['job']['default_transformers'],
            'identity': table_meta.get('identity', []),
            'vrd_filters': table_meta.get('vrd_filters', []),
            'big_table': table_name in big_tables,
            'monitoring': job_config['job']['monitoring']
        }
        
        table_configs.append(table_config)
    
    return table_configs

def main(job_config_path: str, spark=None):
    """Main entry point for multi-table processing"""
    print(f"Loading job config from {job_config_path}")
    job_config = load_job_config(job_config_path)
    
    print("Loading table metadata...")
    metadata_path = job_config['job']['table_metadata_config']
    table_metadata = load_table_metadata(metadata_path)
    
    print("Creating table configurations...")
    table_configs = create_table_configs(job_config, table_metadata)
    print(f"Found {len(table_configs)} tables to process")
    
    # Execute each table pipeline
    # DLT will handle parallelization automatically based on DAG
    for idx, table_config in enumerate(table_configs):
        print(f"\n=== Registering table {idx + 1}/{len(table_configs)}: {table_config['table']} ===")
        coordinator = StreamingPipelineCoordinator(config=table_config, spark=spark)
        coordinator.run()
    
    print(f"\n✅ All {len(table_configs)} tables registered successfully!")
    print("DLT will now process tables according to dependency DAG")
```

**Step 4: Update Databricks Asset Bundle**
```yaml
# resources/chimera_bronze_pipeline.yml
resources:
  pipelines:
    chimera_bronze:
      name: chimera_bronze_${bundle.environment}
      libraries:
        - notebook:
            path: src/pipeline_framework/pipeline_entry.py
      configuration:
        job_config_path: environments/dev_bronze_job.yml
      target: ${bundle.environment}_bronze_chimera
      catalog: ${var.catalog}
```

**Benefits of This Approach:**
1. **Scalability:** Add new tables by adding entry to metadata file
2. **Maintainability:** Central configuration, no duplication
3. **DRY Principle:** Table metadata defined once
4. **Flexibility:** Different configs per environment (dev/stage/prod)
5. **DLT Optimization:** DLT handles parallelization automatically
6. **Monitoring:** Single job to monitor instead of 100+

**Implementation Priority:** Foundational

### 1.1 VRD (Voluntary Data Removal) Transformer (🔴 CRITICAL)

**Why VRD at Bronze Layer?**
VRD (Voluntary Data Removal) filtering must happen **before data enters the system** to comply with GDPR/CCPA "right to be forgotten" requests. If a user requests data deletion, their data should be filtered out during ingestion, not stored and deleted later.

**Current State - Alchemy:**
```python
# Only 1 transformer available
transformers/
└── time_append_transformer.py  # Adds dbx_load_ts timestamp
```

**Production Standard - Wakanda (Bronze Layer):**
```python
class VrdRedactionTransformationStrategy(TransformationStrategy):
    """
    Voluntary Data Removal (VRD) soft delete strategy - If detect certain keyword then prevent 
    the data from being processed (filtered out before storage)
    """
    def _transform(self, df: DataFrame, table_name: str) -> DataFrame:
        vrd_filter = self._data_asset_util.get_vrd_filter_columns(table_name)
        if vrd_filter:
            logger.info(f"Filtering out rows for {table_name}")
            for filter in vrd_filter:
                for col, expr in filter.items():
                    logger.info(f"  Column: {col}, Expression: {expr}")
                    pre_filter_count = df.count()
                    df = df.filter(~eval(expr))  # Filter OUT matching rows
                    post_filter_count = df.count()
                    logger.info("  Removed rows: %s", pre_filter_count - post_filter_count)
        return df
```

**Example Use Case:**
```yaml
# User with id=12345 requested data deletion
# Filter them out at ingestion time
tables:
  - table: callers
    reader: json
    transformers:
      - time_append
      - vrd_filter      # ← CRITICAL: Filter before storage
    loader: append
    vrd_filters:
      - user_id: "F.col('user_id') == F.lit('12345')"
      - phone: "F.col('phone').isin(['555-1234', '555-5678'])"
```

**Proposed Action:**
```python
# transformer/transformers/vrd_transformer.py
from transformer.base_transformer import BaseTransformer
from config.pipeline_config import PipelineConfig
from pyspark.sql import DataFrame
import pyspark.sql.functions as F
import logging

logger = logging.getLogger(__name__)

class VRDTransformer(BaseTransformer):
    """
    Voluntary Removal/Redaction transformer
    Filters out rows matching VRD criteria before storage
    """
    
    def __init__(self, config: PipelineConfig):
        self.config = config
        self.vrd_filters = config.vrd_filters or []
    
    def _transform(self, df: DataFrame) -> DataFrame:
        if not self.vrd_filters:
            return df
        
        logger.info(f"Applying VRD filters to {self.config.table}")
        
        for filter_config in self.vrd_filters:
            for col_name, filter_expr in filter_config.items():
                pre_count = df.count()
                
                # Apply filter (remove matching rows)
                df = df.filter(~eval(filter_expr))
                
                post_count = df.count()
                removed = pre_count - post_count
                
                logger.info(f"VRD Filter on {col_name}: Removed {removed} rows")
        
        return df
```

**YAML Configuration (Bronze Layer):**
```yaml
pipeline:
  catalog: ctl_dev_bronze
  schema: chimeradb
  
  table_template: &table_template
    reader: json
    transformers:
      - time_append   # Add load timestamp
      - vrd_filter    # Filter VRD requests
    loader: append
  
  tables:
    - table: callers
      source_path: s3://redpanda-ingest-raw/public/callers
      <<: *table_template
      vrd_filters:
        - caller_id: "F.col('caller_id').isin(['vrd_123', 'vrd_456'])"
    
    - table: actors
      source_path: s3://redpanda-ingest-raw/public/actors
      <<: *table_template
      vrd_filters:
        - user_id: "F.col('user_id') == F.lit('deleted_user')"
```

**Implementation Priority:** Critical
- [ ] Create `VRDTransformer` class
- [ ] Add `vrd_filters` to `PipelineConfig`
- [ ] Register in `transformer_factory.py`
- [ ] Add unit tests
- [ ] Document VRD filter syntax

---

### 1.2 Operational Monitoring (🔴 CRITICAL)

**Current State - Alchemy:**
```python
# No operational monitoring
# DLT UI provides basic metrics but no alerting or custom metrics
```

**Production Standard - Wakanda:**
```python
# Comprehensive Datadog integration
operational_monitoring/
├── operational_metric.py        # Metric collection wrapper
├── monitoring_system_api.py     # Datadog API client
└── metric.py                    # Metric dataclass

# Metrics tracked per table:
- records_read
- records_written
- records_updated
- records_deleted
- records_skip_deleted
- job_duration
- job_success / job_failure
- data_freshness
```

**Example - Wakanda Monitoring:**
```python
with OperationalMetric(table_name=target_table,
                       labels=labels,
                       monitoring_system=monitoring_system) as oms:
    try:
        # Process data
        source_df = spark.read.parquet(full_load_files)
        
        # Track metrics
        oms.register_records_read(df=source_df)
        oms.register_records_written(df=target_df)
        oms.register_processed_successfully()
        
    except Exception as e:
        logger.exception(e)
        oms.register_processed_failed()
    
oms.send_metrics()  # Push to Datadog
```

**Why This Matters:**
- **Alerting:** Know immediately when pipelines fail
- **SLA Tracking:** Monitor data freshness for downstream consumers
- **Capacity Planning:** Track row counts and processing times
- **Debugging:** Historical metrics help diagnose issues
- **Compliance:** Audit trail of data processing

**Proposed Action:**
```yaml
Phase 1: Core Monitoring Infrastructure
  - Port OperationalMetric class
  - Integrate Datadog API client
  - Add monitoring to pipeline_coordinator.py

Phase 2: DLT-Specific Metrics
  - Extract DLT event logs for tracking
  - Capture streaming checkpoint metrics
  - Monitor Auto Loader file discovery

Phase 3: Alerting
  - Set up Datadog alerts for failures
  - Configure freshness SLAs
  - Dashboard creation
```

**Implementation Approach:**
```python
# loader/loaders/append_loader.py (enhanced)
class AppendPipelineLoader(BasePipelineLoader):
    def build_and_register(self, reader: BaseReader, transformer: BaseTransformer):
        # Initialize monitoring
        monitoring_system = self._get_monitoring_system()
        
        with OperationalMetric(
            table_name=self.config.full_table_name,
            labels=self.config.monitoring_labels,
            monitoring_system=monitoring_system
        ) as oms:
            try:
                # Register streaming table
                self.streaming_builder.register_streaming_table()
                
                # Build append flow with monitoring
                @dlt.append_flow(
                    target=self.config.full_table_name,
                    **self.config.table_properties
                )
                def append_flow():
                    df = reader.read()
                    
                    # Track input
                    oms.register_records_read(df=df)
                    
                    if transformer:
                        df = transformer.transform()(df)
                    
                    # Track output
                    oms.register_records_written(df=df)
                    
                    return df
                
                oms.register_processed_successfully()
                
            except Exception as e:
                logger.exception(f"Pipeline failed: {e}")
                oms.register_processed_failed()
                raise
        
        oms.send_metrics()
```

---

## 2. HIGH PRIORITY GAPS - Production Enhancement

### 2.1 Error Handling & Recovery (🟡 HIGH)

**Current State - Alchemy:**
```python
# Basic DLT retry policies
# No custom error handling
# No graceful degradation for multi-table pipelines
```

**Production Standard - Wakanda (Bronze Layer):**
```python
try:
    # Process table
    self._create_table(...)
    
except Exception as e:
    e = str(e)
    # Handle specific errors gracefully
    if 'is empty' in e:
        logger.warning(f"No new data for: {table_name}")
    else:
        logger.error(f"Exception during processing: {target_table}")
        logger.exception(e)
        oms.register_processed_failed()
        # Continue processing other tables (don't fail entire job)
```

**Note for Bronze Layer:** DLT handles retries and checkpointing automatically. Custom error handling is mainly needed for monitoring/alerting integration.

**Why This Matters:**
- **Resilience:** One table failure shouldn't stop entire pipeline
- **Debugging:** Detailed error context for troubleshooting
- **Operations:** Clear error messages for on-call engineers

**Proposed Action:**
```python
# Add error handling wrapper
class PipelineErrorHandler:
    """Handles pipeline errors with context and retries"""
    
    def __init__(self, config: PipelineConfig, monitoring: OperationalMetric):
        self.config = config
        self.monitoring = monitoring
    t
    def execute_with_retry(self, func, max_retries=3):
        """Execute function with exponential backoff"""
        for attempt in range(max_retries):
            try:
                return func()
            except Exception as e:
                if attempt == max_retries - 1:
                    self._handle_failure(e)
                    raise
                else:
                    time.sleep(2 ** attempt)  # Exponential backoff
    
    def _handle_failure(self, exception: Exception):
        """Log error and send alerts"""
        logger.error(f"Pipeline failed for {self.config.table}: {exception}")
        self.monitoring.register_processed_failed()
        # Send alert to Datadog/PagerDuty
```

---

## 3. NOT NEEDED WITH DLT - Wakanda Patterns That DLT Handles Automatically

### 3.1 Table Categorization & Parallel Processing (✅ DLT NATIVE)

**Wakanda's Manual Approach:**
```python
# Wakanda manually categorizes tables and controls parallelization
table_categories = {
    'small_tables': {
        'tables_for_processing': list(set(job_input["tables_for_processing"])
                                     .difference(set(job_input["big_tables_for_processing"]))),
        'max_workers': job_input["parallelism_small_tables"]  # e.g., 10 workers
    },
    'big_tables': {
        'tables_for_processing': list(set(job_input["tables_for_processing"])
                                     .intersection(set(job_input["big_tables_for_processing"]))),
        'max_workers': job_input["parallelism_big_tables"]  # e.g., 2 workers
    }
}

# Manual parallelization with ThreadPoolExecutor
for category in table_categories.keys():
    with ThreadPoolExecutor(max_workers=table_categories[category]['max_workers']) as executor:
        futures = [executor.submit(self._create_table, schema, table_name, ...)]
        for future in futures:
            future.result()
```

**Why Wakanda Needed This:**
- **Batch Processing Model:** Each job run processes all tables from scratch
- **Manual Resource Control:** ThreadPoolExecutor requires explicit worker limits
- **Protection Against Resource Exhaustion:** Big tables could overwhelm cluster if all run in parallel
- **No Native DAG:** Had to manually orchestrate execution order and concurrency

**Why DLT Doesn't Need This:**

**1. Automatic DAG-Based Parallelization:**
```python
# Alchemy: Register all tables sequentially
for table_config in table_configs:
    coordinator = StreamingPipelineCoordinator(config=table_config, spark=spark)
    coordinator.run()  # Just registers the table

# DLT automatically:
# 1. Builds dependency DAG
# 2. Identifies independent tables
# 3. Executes them in parallel
# 4. Respects dependencies (Silver waits for Bronze)
```

**2. Platform-Managed Resource Optimization:**
- **Adaptive Execution:** DLT dynamically allocates resources based on workload
- **Streaming Model:** Continuous processing vs batch-by-batch
- **Cluster Autoscaling:** Automatically scales up/down based on demand
- **Smart Scheduling:** DLT optimizes execution plan across all tables

**3. No Manual Worker Management Needed:**
```
Wakanda Approach (Manual):
┌─────────────────────────────────────────────────────┐
│  Developer manually defines:                         │
│  • Which tables are "big" vs "small"                 │
│  • max_workers for each category                     │
│  • ThreadPoolExecutor coordination                   │
│  • Error handling for parallel execution             │
└─────────────────────────────────────────────────────┘

DLT Approach (Automatic):
┌─────────────────────────────────────────────────────┐
│  DLT platform automatically:                         │
│  • Analyzes table dependencies                       │
│  • Determines optimal parallelization                │
│  • Manages cluster resources                         │
│  • Handles failures and retries                      │
└─────────────────────────────────────────────────────┘
```

**Real-World Example:**
```yaml
# 100 tables defined in config
tables:
  - callers        # Small, independent
  - actors         # Small, independent
  - messages       # Large, independent
  - conversations  # Large, independent
  # ... 96 more tables
```

**DLT Execution:**
- All independent tables (Bronze layer) start **in parallel automatically**
- DLT manages cluster resources to prevent overload
- No need to pre-categorize as "big" or "small"
- Autoscaling handles resource needs dynamically

**Conclusion:**

✅ **DO NOT implement manual table categorization**
- DLT's native parallelization is superior to manual ThreadPoolExecutor
- Platform handles optimization better than manual configuration
- Reduces operational complexity and maintenance burden
- Leverages Databricks' continuous platform improvements

❌ **Remove from implementation plan:**
- No `big_table` flags needed in config
- No `parallelism_small_tables` / `parallelism_big_tables` settings
- No manual ThreadPoolExecutor coordination
- No table category logic in pipeline code

**Monitoring Recommendation:**
- Use DLT UI to observe actual parallelization patterns
- Monitor cluster utilization to validate autoscaling effectiveness
- If specific tables cause issues, address via DLT table properties (not categorization)

---

### 3.2 Schema Evolution Control (✅ DLT NATIVE)

**Production Standard - Wakanda:**
```python
# Enable schema evolution globally
self.enable_schema_evolution(spark)

# Per-write schema evolution
source_df.write.option("mergeSchema", "true").mode("overwrite").saveAsTable(target_table)

# Schema evolution in merge
(delta_target_table
 .merge(source=update_insert_df, condition=join_condition_merge)
 .withSchemaEvolution()  # ← Explicit schema evolution
 .whenMatchedUpdateAll()
 .whenNotMatchedInsertAll()
 .execute())
```

**Current Approach - Alchemy:**
```python
# Auto Loader handles schema inference
# DLT handles schema evolution automatically
```

**Recommendation:**
- **Current approach is good for most cases**
- Add explicit schema control for sensitive tables
- Add schema validation transformer for critical fields