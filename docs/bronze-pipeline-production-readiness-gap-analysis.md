# Alchemy Production Readiness - Gap Analysis & Implementation Roadmap

---

> **📝 UPDATE (December 2025):** Multi-table processing has been implemented using the simplified YAML-based approach. See [IMPLEMENTATION_SUMMARY.md](./IMPLEMENTATION_SUMMARY.md) for details and [MULTI_TABLE_CONFIGURATION_GUIDE.md](./MULTI_TABLE_CONFIGURATION_GUIDE.md) for usage instructions.

---

## Summary

This gap analysis compares production features between **Wakanda** (legacy) and **Alchemy** (DLT-based) data pipelines to establish a clear roadmap for achieving production readiness.

**Pipeline Mapping:**
- Wakanda `raw_to_landing` → Alchemy **Bronze Pipeline** (S3 → Bronze tables)
- Wakanda `landing_to_transformation` → Alchemy **Silver Pipeline** (Bronze → Silver tables)

### Alchemy Architecture Strengths
✅ **Modern DLT-based framework** with declarative pipelines  
✅ **YAML-driven configuration** with excellent modularity  
✅ **Factory pattern** for readers, transformers, and loaders  
✅ **Serverless execution** on Databricks  

### Critical Gaps Identified

| Feature Category | Bronze Status | Silver Status | Priority |
|------------------|---------------|---------------|----------|
| **Multi-Table Processing** | ✅ **IMPLEMENTED** (Dec 2025) | ✅ **IMPLEMENTED** (Dec 2025) | ✅ COMPLETE |
| **Centralized Table Metadata** | ✅ **IMPLEMENTED** (YAML-based) | ✅ **IMPLEMENTED** (YAML-based) | ✅ COMPLETE |
| **VRD (Data Removal)** | ✅ **IMPLEMENTED** (`VRDTransformer`) | ✅ **IMPLEMENTED** (`VRDTransformer`) | ✅ COMPLETE |
| **Type Casting** | ✅ **IMPLEMENTED** (`TypeCastTransformer`) | ✅ **IMPLEMENTED** (`TypeCastTransformer`) | ✅ COMPLETE |
| **Operational Monitoring** | ❌ No Datadog integration | ❌ No Datadog integration | 🔴 CRITICAL |
| **Decryption** | N/A (Bronze scope) | ❌ Not implemented | 🔴 CRITICAL |
| **PII Scrubbing** | N/A (Bronze scope) | ❌ Not implemented | 🔴 CRITICAL |
| **Field Redaction** | N/A (Bronze scope) | ❌ Not implemented | 🟡 HIGH |
| **Error Handling & Alerting** | ⚠️ Basic DLT retry only | ⚠️ Basic DLT retry only | 🟡 HIGH |

---

## PART 1: BRONZE PIPELINE (Raw → Bronze Layer)

### Overview: Bronze Pipeline Scope
The Bronze pipeline ingests raw data from S3 into Delta tables with **minimal transformation**. Data remains largely unchanged from source, with these core requirements:
- ✅ Auto Loader for streaming ingestion
- ✅ Timestamping (load metadata)
- ✅ VRD filtering (right to be forgotten)
- ⚠️ Multi-table orchestration
- ⚠️ Operational monitoring

---

## 1. BRONZE PIPELINE GAPS

### 1.1 Multi-Table Configuration & Orchestration (🔴 CRITICAL)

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
- [ ] Create centralized table metadata registry (`config/table_metadata/chimera_bronze_tables.yaml`)
- [ ] Create job-level configuration with table lists (`environments/dev_bronze_job.yml`)
- [ ] Enhance `pipeline_entry.py` to load multiple table configs
- [ ] Update Databricks Asset Bundle for multi-table pipeline
- [ ] Add unit tests for multi-table coordinator

---

### 1.2 VRD (Voluntary Data Removal) Transformer (✅ IMPLEMENTED)

**STATUS: COMPLETE** - VRD transformer already exists in Alchemy!

**File:** `/src/pipeline_framework/transformer/transformers/vrd_transformer.py`

**Current Implementation:**
```python
class VRDTransformer(BaseTransformer):
    """
    Filters out rows matching VRD criteria before storage.
    Critical for GDPR/CCPA "right to be forgotten" compliance.
    """
    
    def _transform(self, df: DataFrame) -> DataFrame:
        if not self.vrd_filters:
            return df
        
        for filter_config in self.vrd_filters:
            for col_name, filter_expr in filter_config.items():
                # Apply filter - remove rows matching the expression
                df = df.filter(~eval(filter_expr, {"__builtins__": {}}, {"F": F, "df": df}))
        
        return df
```

**YAML Configuration Example:**
```yaml
pipeline:
  tables:
    - table: callers
      source_path: s3://redpanda-ingest-raw/public/callers
      reader: json
      loader: append
      transformers:
        - time_append
        - vrd_filter      # ← Already available!
      otherproperties:
        vrd_filters:
          - user_id: "F.col('user_id').isin(['deleted_user_1', 'deleted_user_2'])"
          - phone: "F.col('phone') == F.lit('555-REDACT')"
```

**Why This Matters:**
- ✅ Prevents storing data from users who requested deletion
- ✅ Filters happen **before** data hits Bronze tables
- ✅ GDPR/CCPA compliant data handling
- ✅ No rework needed - feature complete

**Action Items:**
- [x] VRD transformer implementation - **COMPLETE**
- [ ] Document VRD usage in team wiki
- [ ] Add VRD filter examples to bronze pipeline templates
- [ ] Add integration tests with VRD filters

---

### 1.3 Operational Monitoring (🔴 CRITICAL)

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

**Implementation Priority:** CRITICAL
- [ ] Port `OperationalMetric` class from Wakanda
- [ ] Integrate Datadog API client
- [ ] Add monitoring to `pipeline_coordinator.py`
- [ ] Extract DLT event logs for tracking
- [ ] Capture streaming checkpoint metrics
- [ ] Monitor Auto Loader file discovery
- [ ] Set up Datadog alerts for failures
- [ ] Configure freshness SLAs
- [ ] Dashboard creation

---

### 1.4 Error Handling & Recovery (🟡 HIGH)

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

**Implementation Priority:** HIGH
- [ ] Create `PipelineErrorHandler` class
- [ ] Add error context collection
- [ ] Integrate with monitoring system for alerts
- [ ] Add exponential backoff retry logic
- [ ] Document error handling patterns

---

### 2.1 Table Categorization & Parallel Processing (✅ DLT NATIVE)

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

---

## PART 2: SILVER PIPELINE (Bronze → Silver Layer)

### Overview: Silver Pipeline Scope
The Silver pipeline transforms Bronze data into business-ready tables with:
- ✅ CDC consolidation (merge/upsert logic)
- ❌ Decryption of encrypted fields
- ❌ PII scrubbing/redaction
- ❌ Type casting and field transformations
- ❌ Phone number normalization
- ⚠️ Multi-table orchestration
- ⚠️ Operational monitoring

**Current State - Alchemy Silver:**
- Basic CDC consolidation notebook exists (`cdc_consolidation_silver_etl.ipynb`)
- Single DLT pipeline using `create_auto_cdc_flow()`
- No transformation logic beyond CDC merge
- No decryption, scrubbing, or type casting

---

## 3. SILVER PIPELINE GAPS

### 3.1 Decryption Transformation (🔴 CRITICAL)

**Current State - Alchemy:**
```python
# No decryption capability
```

**Production Standard - Wakanda:**
```python
class DecryptionAES256CBCTransformationStrategy(TransformationStrategy):
    """AES256CBC decryption for encrypted fields"""
    
    def __init__(self, encryption_key_secret_arn: str, encryption_key_aws_region: str):
        encryption_key = get_secret_from_aws_secret_manager(
            encryption_key_secret_arn, 
            encryption_key_aws_region
        )
        aes_dc = DecryptionContext(
            strategy=AES256CBCDecryptStrategy(encryption_key=encryption_key)
        )
        
        def decrypt(payload: str) -> str:
            return aes_dc.decrypt_ctl_payload(encrypted_payload=payload)
        
        self._decrypt_udf = F.udf(decrypt, StringType())

    def _transform(self, df: DataFrame, table_name: str) -> DataFrame:
        columns_to_decrypt = self._data_asset_util.get_decrypt_columns(table_name)
        if columns_to_decrypt:
            for column in columns_to_decrypt:
                df = df.withColumn(column, self._decrypt_udf(F.col(column)))
        return df
```

**Wakanda Configuration:**
```yaml
# From ctl-dev-platform-db.yaml
actor:
  identity: [id]
  decrypt: [address, city]    # ← Decrypt these fields
  trim_phone_number: [address]
  md5_check_sum: [address, city, state]

conversation:
  identity: [id]
  decrypt: [supervisor_notes]  # ← Decrypt this field
  scrubbing: [supervisor_notes]
```

**Implementation Priority:** CRITICAL (Silver layer)
- [ ] Port CTL decryptor library as dependency
- [ ] Create `DecryptionTransformer` class
- [ ] Add AWS Secrets Manager integration
- [ ] Add `decrypt` field to table metadata
- [ ] Register in transformer factory
- [ ] Add unit tests with test encryption keys

---

### 3.2 PII Scrubbing Transformation (🔴 CRITICAL)

**Current State - Alchemy:**
```python
# No PII scrubbing capability
```

**Production Standard - Wakanda:**
```python
class ScrubbingTransformationStrategy(TransformationStrategy):
    """
    Applies PII scrubbing strategies (keyword-based or PrivateAI)
    """
    def __init__(self, scrub_strategy: ScrubberStrategy):
        scrub_context = ScrubberContext(strategy=scrub_strategy)
        
        def scrub(payload: str) -> str:
            return scrub_context.post(text=payload)
        
        self._scrub_udf = F.udf(scrub, StringType())
    
    def _transform(self, df: DataFrame, table_name: str) -> DataFrame:
        columns_to_scrub = self._data_asset_util.get_scrubbing_columns(table_name)
        scrubbing_filter = self._data_asset_util.get_scrubbing_filter_columns(table_name)
        
        if columns_to_scrub:
            for column in columns_to_scrub:
                if scrubbing_filter and column in scrubbing_filter.keys():
                    # Conditional scrubbing
                    df = df.withColumn(
                        column, 
                        F.when(eval(scrubbing_filter[column]), 
                               self._scrub_udf(F.col(column)))
                        .otherwise(F.col(column))
                    )
                else:
                    df = df.withColumn(column, self._scrub_udf(F.col(column)))
        return df

# Batch processing variant for performance
class BatchScrubbingTransformationStrategy(TransformationStrategy):
    """Process multiple values at once to PrivateAI API"""
    
    def __init__(self, scrub_strategy: ScrubberStrategy, batch_size: int = 1000):
        self._batch_size = batch_size
        # ... implements mini-batch API calls for efficiency
```

**Scrubbing Strategies Available:**
1. **Keyword-based** (`ScrubberBasedOnKeyWords`) - Pattern matching
2. **PrivateAI** (`ScrubberPrivateAI`) - ML-based PII detection
3. **PrivateAI REST API** (`ScrubberPrivateAIRESTAPI`) - REST endpoint
4. **Batch PrivateAI** (`BatchScrubberPrivateAIRESTAPI`) - Optimized batch processing

**Wakanda Configuration:**
```yaml
# Job config
tables_for_scrubbing: [action_item, conversation, message]

# Transformation strategies
scrubbing: 
  strategy: "privateai_restapi_batch"
  strategy_params:
    batch_size: 100
    privateai_config:
      url: "https://private-ai.private.ctl-dev.ctlinternal.org:443"
      api_key: null
      entity_types:
        - ENABLE: [EMAIL_ADDRESS, PHONE_NUMBER, SSN, NAME]
        - DISABLE: [DATE, LOCATION_CITY, GENDER]
    tables_for_processing: [message, conversation]
```

**Implementation Priority:** CRITICAL (Silver layer)
- [ ] Port PII scrubber library dependencies
- [ ] Create `ScrubbingTransformer` class with strategy pattern
- [ ] Implement keyword-based scrubbing (default)
- [ ] Integrate PrivateAI REST API scrubber
- [ ] Add batch processing optimization
- [ ] Add `scrubbing` field to table metadata
- [ ] Add conditional scrubbing filters
- [ ] Add unit tests with sample PII data

---

### 3.3 Type Casting Transformation (🟡 HIGH)

**Current State - Alchemy:**
```python
# No type casting capability
```

**Production Standard - Wakanda:**
```python
class DefaultCastColumnTypeStrategy(TransformationStrategy):
    """Cast columns to specified data types"""
    
    def _transform(self, df: DataFrame, table_name: str) -> DataFrame:
        columns_to_cast = self._data_asset_util.get_cast_expression(table_name)
        if columns_to_cast:
            for column, cast_type in columns_to_cast.items():
                logger.info(f"Change column type of {column} to {cast_type}")
                df = df.withColumn(column, F.col(column).cast(cast_type))
        return df
```

**Wakanda Configuration:**
```yaml
survey_value:
  identity: [id]
  cast_expression:
    value: "string"      # Cast value column to string type
    created_at: "timestamp"
```

**Implementation Priority:** HIGH
- [ ] Create `TypeCastTransformer` class
- [ ] Add `cast_expression` to table metadata
- [ ] Support all Spark data types
- [ ] Add validation for cast operations
- [ ] Add unit tests

---

### 3.4 Field Redaction Transformation (🟡 HIGH)

**Current State - Alchemy:**
```python
# No field redaction capability
```

**Production Standard - Wakanda:**
```python
class RedactFieldsTransformationStrategy(TransformationStrategy):
    """Redact sensitive fields by replacing with [redacted]"""
    
    def _transform(self, df: DataFrame, table_name: str) -> DataFrame:
        columns_to_redact = self._data_asset_util.get_redact_columns(table_name)
        redact_filter = self._data_asset_util.get_redact_filter_columns(table_name)
        
        if columns_to_redact:
            for column in columns_to_redact:
                if redact_filter and column in redact_filter.keys():
                    # Conditional redaction
                    df = df.withColumn(
                        column, 
                        F.when(eval(redact_filter[column]), F.lit('[redacted]'))
                        .otherwise(F.col(column))
                    )
                else:
                    # Full redaction
                    df = df.withColumn(column, F.lit('[redacted]'))
        return df
```

**Wakanda Configuration:**
```yaml
actor:
  identity: [id]
  redaction: [connection_id, ip_address]  # Always redact these
  redact_filter:
    phone_number: "F.col('phone_verified') == False"  # Conditional redaction
```

**Implementation Priority:** HIGH
- [ ] Create `RedactionTransformer` class
- [ ] Add `redaction` field to table metadata
- [ ] Add conditional redaction filters
- [ ] Add unit tests

---

### 3.5 Phone Number Normalization (🟡 MEDIUM)

**Current State - Alchemy:**
```python
# No phone number normalization
```

**Production Standard - Wakanda:**
```python
class TrimPhoneNumberDefaultTransformationStrategy(TrimPhoneNumberTransformationStrategy):
    """Default/legacy phone number trimming"""
    
    def trim_phone_number(payload: str) -> str:
        if payload and len(payload) >= 10 and len(payload) <= 13:
            offset = len(payload) - 10
            length = 6
            return payload[offset:offset + length]
        else:
            return 'NA'

class TrimPhoneNumberForceTransformationStrategy(TrimPhoneNumberTransformationStrategy):
    """Force trim using phonenumbers library"""
    
    def trim_phone_number(payload: str) -> str:
        if not payload:
            return None
        text_clean = re.sub(r"[^A-Za-z0-9]", "", payload)
        pattern = r"^(?![A-Za-z])\+?\d{7,12}$"
        if bool(re.match(pattern, text_clean)):
            phone_number_parsed = phonenumbers.parse(text_clean, "US")
            parsed_text = geocoder.description_for_number(phone_number_parsed, 'en')
            return [parsed_text]
        return None
```

**Wakanda Configuration:**
```yaml
actor:
  identity: [id]
  trim_phone_number: [address, phone_number]

# Strategy selection
trim_phone_number:
  strategy: "force"  # or "default", or "privateai_restapi"
  strategy_params:
    tables_for_processing: [actor, message]
```

**Implementation Priority:** MEDIUM
- [ ] Create `PhoneNormalizationTransformer` class
- [ ] Add default trimming strategy
- [ ] Add phonenumbers library integration
- [ ] Add `trim_phone_number` to table metadata
- [ ] Add unit tests

---

### 3.6 Multi-Table Silver Pipeline (🔴 CRITICAL)

**Current State - Alchemy:**
- Single-table CDC consolidation notebook
- No multi-table orchestration

**Production Standard - Wakanda:**
```python
# landing_to_transformation/platformdb_job.py
tables_for_processing = job_input["tables_for_processing"]
tables_for_decryption = job_input["tables_for_decryption"]
tables_for_scrubbing = job_input["tables_for_scrubbing"]

# Process each category with parallelization
table_categories = {
    'small_tables': {
        'tables_for_processing': list(set(tables) - set(big_tables)),
        'max_workers': parallelism_small_tables
    },
    'big_tables': {
        'tables_for_processing': big_tables,
        'max_workers': parallelism_big_tables
    }
}

for category in table_categories:
    with ThreadPoolExecutor(max_workers=category['max_workers']) as executor:
        futures = [executor.submit(
            self._transform_and_create_table,
            source_schema, target_schema, table_name,
            decrypt_func, scrub_func, cast_func
        ) for table_name in category['tables_for_processing']]
```

**Needed for Alchemy:**
Similar to Bronze, Silver needs multi-table orchestration with:
- Centralized table metadata (with transformation specs)
- Job-level configuration
- DLT native parallelization (no ThreadPoolExecutor needed)

**Implementation Priority:** CRITICAL
- [ ] Extend bronze multi-table pattern to silver
- [ ] Add transformation specs to table metadata
- [ ] Create silver job configuration
- [ ] Update silver pipeline coordinator
- [ ] Add integration tests

---

### 3.7 Silver Operational Monitoring (🔴 CRITICAL)

Same monitoring gaps as Bronze - see Section 1.3.

Additional Silver-specific metrics:
- Records decrypted per table
- PII entities detected and scrubbed
- Type cast failures
- Transformation errors per table
- CDC merge statistics (inserts/updates/deletes)

**Implementation Priority:** CRITICAL
- [ ] Add transformation-specific metrics
- [ ] Track PII scrubbing counts
- [ ] Monitor decryption failures
- [ ] Dashboard for Silver layer health

---

## 4. APPENDIX

### A. Wakanda vs Alchemy Architecture Comparison

**Wakanda Architecture:**
```
Raw S3 → Spark Batch Job → Landing Tables (merge/append)
         ↓
         ThreadPoolExecutor (manual parallelization)
         ↓
         Table-by-table processing
         ↓
Landing → Spark Batch Job → Transform Tables (decrypt/scrub/cast)
         ↓
         Manual schema evolution
         ↓
         Datadog metrics push
```

**Alchemy Architecture:**
```
Raw S3 → DLT Auto Loader → Bronze Tables (streaming append)
         ↓
         DLT DAG (automatic parallelization)
         ↓
         VRD filtering
         ↓
Bronze → DLT CDC Flow → Silver Tables (streaming merge)
         ↓
         Transformations (decrypt/scrub/cast)
         ↓
         DLT native monitoring + Datadog integration
```

### B. Table Metadata Example (Complete)

```yaml
# config/table_metadata/platform_db_silver.yaml
tables:
  actor:
    # Identity
    identity: [id]
    
    # Bronze → Silver transformations
    decrypt: [address, city]
    trim_phone_number: [address]
    redaction: [connection_id, ip_address]
    
    # Conditional transformations
    scrubbing_filter:
      address: "F.col('address_verified') == True"
    
    # Type casting
    cast_expression:
      created_at: "timestamp"
      updated_at: "timestamp"
    
    # VRD (Bronze layer)
    vrd_filters:
      - actor_id: "F.col('actor_id').isin(vrd_actor_ids)"
    
    # CDC configuration (Silver layer)
    primary_keys: [id]
    sequence_by: [updated_at]
    
    # Checksums
    md5_check_sum: [address, city, state]

  message:
    identity: [id]
    decrypt: [body]
    scrubbing: [body, supervisor_notes]
    cast_expression:
      sent_at: "timestamp"
    primary_keys: [id]
    sequence_by: [sent_at]
```

### C. References

- [Databricks DLT Documentation](https://docs.databricks.com/delta-live-tables/index.html)
- [Auto Loader Guide](https://docs.databricks.com/ingestion/auto-loader/index.html)
- [PrivateAI API Docs](https://docs.private-ai.com/)
- Wakanda codebase: `/Users/Ankit/projects/wakanda/etl-jobs`
- Alchemy codebase: `/Users/Ankit/projects/alchemy`

---
