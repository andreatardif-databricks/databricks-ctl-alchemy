# Quarantine Table Workflow Documentation

## Overview

The Quarantine Table system is a sophisticated data recovery mechanism implemented in the CTL Alchemy pipeline framework. It automatically captures corrupted, invalid, or transformation-failed records in a dedicated quarantine table, allowing data engineers to manually fix the data and replay it through transformations until it successfully processes.

This document provides a comprehensive guide to understanding, troubleshooting, and managing the quarantine table workflow.

---

## 🆕 NEW ARCHITECTURE: Universal Quarantine Table (Current Approach)

### Executive Summary

The pipeline framework has transitioned from a **per-table quarantine architecture** to a **single universal quarantine table** approach. This new design significantly simplifies management, reduces table sprawl, and improves observability across all pipelines.

**Key Change**: Replace multiple table-specific quarantine tables with ONE generic quarantine table: `{catalog}.system.quarantine_records`

### New Approach: Single Universal Quarantine Table

#### What Changed

| Aspect | Old Approach | New Approach |
|--------|-------------|--------------|
| **Quarantine Storage** | One table per source table (e.g., `callers_quarantine`, `counselors_quarantine`) | Single generic table for ALL sources: `ctl_dev_silver.system.quarantine_records` |
| **Table Count** | 100 source tables = 100 quarantine tables | 100 source tables = 1 quarantine table |
| **Schema Definition** | Table-specific schema matching source structure | Schema-agnostic with JSON serialization |
| **Record Identification** | Implicit (table name) | Explicit (columns: `source_table`, `source_catalog`, `source_schema`) |
| **Record Data Storage** | Full columns (same as source) | JSON-serialized in `record_data` column |
| **Discovery Mechanism** | Query specific table | Query single table, filter by `source_table` |
| **Operational Overhead** | High (manage many table-specific flows) | Low (centralized management) |
| **Scalability** | Limited (each table needs its own infrastructure) | Unlimited (add tables without creating new tables) |

#### New Universal Quarantine Table Schema

```sql
CREATE TABLE ctl_dev_silver.system.quarantine_records (
  -- Source Identification
  source_table          STRING NOT NULL,      -- Table name (e.g., "callers", "counselors")
  source_catalog        STRING,               -- Source catalog (e.g., "ctl_dev_silver")
  source_schema         STRING,               -- Source schema (e.g., "chimeradb")
  
  -- Record Data
  record_data           STRING NOT NULL,      -- JSON-serialized original record
  
  -- Error Tracking
  error_details         ARRAY<STRUCT<
    error_code: STRING,                       -- Error category
    field: STRING,                            -- Affected field name
    error_message: STRING,                    -- Error description
    exception: STRING                         -- Stack trace
  >>,
  
  -- Recovery Management
  recovery_status       STRING,               -- READY, FIXING, REPROCESSING, SUCCESS, FAILED
  reprocessing_id       STRING,               -- Surrogate key for tracking replay attempts
  last_modified_time    TIMESTAMP,            -- For CDC merge sequencing
  
  -- Observability
  pipeline_name         STRING,               -- Pipeline name (e.g., "callers_silver_pipeline")
  job_run_id            STRING,               -- Databricks job run ID
  pipeline_id           STRING,               -- DLT pipeline ID
  environment           STRING,               -- dev/stg/prod
  
  -- Constraints
  PRIMARY KEY (source_table, reprocessing_id)
);
```

#### Example: New vs Old Quarantine Table Structure

**OLD APPROACH:**
```sql
-- MANY tables created per source:
CREATE TABLE ctl_dev_silver.chimeradb.callers_quarantine (
  id BIGINT,
  name STRING,
  email STRING,
  error_details ARRAY<...>,
  recovery_status STRING,
  reprocessing_id STRING,
  last_modified_time TIMESTAMP
);

CREATE TABLE ctl_dev_silver.chimeradb.counselors_quarantine (
  id BIGINT,
  name STRING,
  department_id INT,
  error_details ARRAY<...>,
  recovery_status STRING,
  reprocessing_id STRING,
  last_modified_time TIMESTAMP
);
-- ... plus one per table
```

**NEW APPROACH:**
```sql
-- ONE table for everything:
CREATE TABLE ctl_dev_silver.system.quarantine_records (
  source_table STRING,           -- "callers" or "counselors"
  source_schema STRING,          -- "chimeradb"
  record_data STRING,            -- JSON: {"id": 123, "name": "John", "email": "..."}
  error_details ARRAY<...>,
  recovery_status STRING,
  reprocessing_id STRING,
  last_modified_time TIMESTAMP,
  environment STRING
);

-- Query for specific source table:
SELECT * FROM ctl_dev_silver.system.quarantine_records 
WHERE source_table = 'callers' AND recovery_status = 'failed';
```

### Migration Path: Why Universal Quarantine?

#### Problem with Old Approach
1. **Table Sprawl**: 100 tables = 100 quarantine tables (200 total tables)
2. **Maintenance Burden**: Each table needs its own DLT flow configuration
3. **Discovery Friction**: Data engineers must know exact quarantine table names
4. **Schema Lock-in**: If source schema changes, quarantine schema must change too
5. **Operational Overhead**: 2x the pipeline registration boilerplate

#### Solution: Universal Quarantine Table
1. **Unified Storage**: All errors in one place regardless of source
2. **Schema Agnostic**: Record data stored as JSON, survives schema changes
3. **Centralized Queries**: Single point to check for failures across all tables
4. **Simpler Operations**: One flow registration per table (not two)
5. **Clear Tracking**: Every record knows its origin via `source_table`, `source_catalog`, `source_schema`

### Implementation: Code Changes

#### MergeLoader: Building the Universal Quarantine

**Location**: [src/pipeline_framework/loader/loaders/merge_loader.py](src/pipeline_framework/loader/loaders/merge_loader.py)

```python
def build_and_register(self, reader, transformer, quarantine_name):
    # OLD: target_q_table = f"{self.config.catalog}.{self.config.schema}.{self.config.table}_quarantine"
    # NEW: Use generic quarantine table in system schema
    generic_quarantine_table = f"{self.config.catalog}.system.quarantine_records"
    
    # Register the universal quarantine merge flow
    if layer == "silver":
        StreamingTableBuilder.quarantine_merge_flow(
            generic_quarantine_table=generic_quarantine_table,
            source=full_view_name,
            config=self.config,
            condition="error_details IS NOT NULL",
            flow_name=f"quarantine_merge_{self.config.table}",
        )
```

#### StreamingTableBuilder: Universal Merge Flow

**Location**: [src/pipeline_framework/loader/streaming_table_builder.py](src/pipeline_framework/loader/streaming_table_builder.py)

```python
@classmethod
def quarantine_merge_flow(cls, generic_quarantine_table, source, config, ...):
    """
    Builds a merge flow that serializes failed records to the GENERIC quarantine table.
    This replaces the per-table quarantine approach with a single generic table.
    """
    
    @dp.view(name=f"{safe_name}_prepared")
    def prepare_data():
        df = spark.sql(src) if is_sql else dlt.read_stream(src)
        
        # Generate reprocessing_id for new failures
        df = df.withColumn(
            "reprocessing_id",
            when(
                col("error_details").isNotNull() & col("reprocessing_id").isNull(),
                expr("uuid()"),  # NEW: Generate unique ID
            ).otherwise(col("reprocessing_id")),
        )
        
        # Serialize entire record to JSON (schema-agnostic)
        record_columns = [c for c in df.columns if c not in quarantine_columns]
        record_struct = struct(*[col(c) for c in record_columns])
        df = df.withColumn("record_data", to_json(record_struct))  # NEW: JSON serialization
        
        # Add source identification (NEW)
        df = df.withColumn("source_table", lit(config.table))
        df = df.withColumn("source_catalog", lit(config.catalog))
        df = df.withColumn("source_schema", lit(config.schema))
        
        return df
```

### Catalog Architecture: Before and After

#### OLD: Multiple Quarantine Tables
```
Silver Catalog (ctl_external_contractors_v4c_silver)
└── chimeradb
    ├── employee (main table)
    ├── employee_quarantine (quarantine)
    ├── department (main table)
    ├── department_quarantine (quarantine)
    ├── job_title (main table)
    ├── job_title_quarantine (quarantine)
    └── ... [one per source table]
```

#### NEW: Single Universal Quarantine Table
```
Silver Catalog (ctl_external_contractors_v4c_silver)
├── chimeradb
│   ├── employee (main table)
│   ├── department (main table)
│   ├── job_title (main table)
│   └── ... [main tables only]
└── system (NEW schema)
    └── quarantine_records (universal quarantine)
```

### Querying the Universal Quarantine

#### Find Failed Records for Specific Table

```sql
SELECT 
    reprocessing_id,
    from_json(record_data, 'STRUCT<id: BIGINT, name: STRING>') as parsed_record,
    error_details,
    recovery_status,
    last_modified_time,
    environment
FROM ctl_dev_silver.system.quarantine_records
WHERE source_table = 'callers'
  AND recovery_status = 'failed'
  AND environment = 'dev'
ORDER BY last_modified_time DESC;
```

#### Find All Failed Records Across All Tables

```sql
SELECT 
    source_table,
    COUNT(*) as failure_count,
    MAX(last_modified_time) as last_failed_at
FROM ctl_dev_silver.system.quarantine_records
WHERE recovery_status = 'failed'
GROUP BY source_table
ORDER BY failure_count DESC;
```

#### Check Recovery Success Rate (NEW Visibility)

```sql
SELECT 
    source_table,
    recovery_status,
    COUNT(*) as count,
    ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (PARTITION BY source_table), 2) as percentage
FROM ctl_dev_silver.system.quarantine_records
WHERE environment = 'dev'
GROUP BY source_table, recovery_status
ORDER BY source_table, recovery_status;
```

### Benefits Summary

| Benefit | Impact |
|---------|--------|
| **Single Source of Truth** | All quarantine data in one place reduces operational confusion |
| **Scalable** | Add 1000 tables without increasing quarantine infrastructure |
| **Schema Evolution** | JSON storage survives source schema changes gracefully |
| **Cross-Table Queries** | Unified queries across all pipelines for observability |
| **Simpler Operations** | Fewer DLT flows, fewer table registrations, fewer permissions to manage |
| **Improved Debugging** | One place to check for failures across entire platform |
| **Audit Trail** | Centralized logging with pipeline context (environment, job_run_id, pipeline_id) |

---

## Table of Contents

1. [🆕 New Architecture: Universal Quarantine Table](#-new-architecture-universal-quarantine-table-current-approach)
   - [New Approach: Single Universal Quarantine Table](#new-approach-single-universal-quarantine-table)
   - [Migration Path: Why Universal Quarantine?](#migration-path-why-universal-quarantine)
   - [Implementation: Code Changes](#implementation-code-changes)
   - [Benefits Summary](#benefits-summary)
2. [Legacy Approach: Table-Specific Quarantine (Old Architecture)](#legacy-approach-table-specific-quarantine-old-architecture)
3. [Architecture Overview](#architecture-overview)
4. [How Corrupted Data is Captured](#how-corrupted-data-is-captured)
5. [Quarantine Table Structure](#quarantine-table-structure)
   - [Schema Definition: New vs Old Approaches](#schema-definition-new-vs-old-approaches)
   - [Common Operations: Old vs New Approach](#common-operations-old-vs-new-approach)
6. [Data Replay and Recovery](#data-replay-and-recovery)
7. [Implementation Details](#implementation-details)
8. [Migration Guide: From Table-Specific to Universal Quarantine](#migration-guide-from-table-specific-to-universal-quarantine-new-vs-old)
   - [Key Differences: Implementation Perspective](#key-differences-implementation-perspective)
   - [Data Migration Steps](#data-migration-how-to-transition)
   - [Backward Compatibility](#backward-compatibility-if-you-still-have-old-tables)
   - [Monitoring the Transition](#monitoring-the-transition)
9. [Troubleshooting Guide](#troubleshooting-guide)

---

## Legacy Approach: Table-Specific Quarantine (Old Architecture)

### Overview

The original quarantine table design used **one dedicated quarantine table per source table**. This approach was intuitive but created operational challenges as the platform scaled.

### Old Architecture Details

#### Problem Definition
- **100 source tables** = **100 quarantine tables**
- Each table required its own:
  - DLT flow registration
  - Schema definition
  - Naming convention tracking
  - Permission management
- Schema changes in the source required corresponding quarantine schema changes
- Querying across all failures required complex multi-table UNION queries
- No centralized observability

#### Old Quarantine Table Naming Convention
```
Old format: {catalog}.{schema}.{table_name}_quarantine

Examples:
- ctl_dev_silver.chimeradb.callers_quarantine
- ctl_dev_silver.chimeradb.counselors_quarantine
- ctl_dev_silver.chimeradb.services_quarantine
- ctl_dev_silver.chimeradb.departments_quarantine
```

#### Old Schema Pattern
```sql
-- Every table had its own quarantine table with matching schema
CREATE TABLE ctl_dev_silver.chimeradb.callers_quarantine (
  -- Original source columns
  id BIGINT,
  name STRING,
  email STRING,
  phone STRING,
  created_at TIMESTAMP,
  updated_at TIMESTAMP,
  
  -- Quarantine-specific columns
  error_details ARRAY<STRUCT<
    error_code: STRING,
    field: STRING,
    error_message: STRING,
    exception: STRING
  >>,
  recovery_status STRING,
  reprocessing_id STRING,
  last_modified_time TIMESTAMP
);
```

**Challenge**: If `callers` table added a new column, `callers_quarantine` schema must also be updated.

#### Old DLT Flow Registration
```python
# OLD: Required per-table flow registration
for table in tables:
    # Main flow
    StreamingTableBuilder.register_cdc_flow(
        target=f"{catalog}.{schema}.{table}",
        source=f"{table}_view",
        ...
    )
    
    # Separate quarantine flow (duplicated for each table)
    StreamingTableBuilder.register_cdc_flow(
        target=f"{catalog}.{schema}.{table}_quarantine",
        source=f"{table}_view",
        condition="error_details IS NOT NULL",
        ...
    )
```

#### Old Discovery Mechanism
```sql
-- To find failed records, you had to know the exact quarantine table name
SELECT * FROM ctl_dev_silver.chimeradb.callers_quarantine WHERE recovery_status = 'failed';
SELECT * FROM ctl_dev_silver.chimeradb.counselors_quarantine WHERE recovery_status = 'failed';
SELECT * FROM ctl_dev_silver.chimeradb.services_quarantine WHERE recovery_status = 'failed';

-- Cross-table visibility required UNION queries
SELECT 'callers' as source_table, * FROM ctl_dev_silver.chimeradb.callers_quarantine WHERE recovery_status = 'failed'
UNION ALL
SELECT 'counselors' as source_table, * FROM ctl_dev_silver.chimeradb.counselors_quarantine WHERE recovery_status = 'failed'
UNION ALL
SELECT 'services' as source_table, * FROM ctl_dev_silver.chimeradb.services_quarantine WHERE recovery_status = 'failed';
```

### Why We Moved Away

| Pain Point | Old Approach Impact |
|-----------|-------------------|
| **Scalability** | Adding 100 tables meant creating 100 new infrastructure objects |
| **Maintenance** | Any framework change needed updating in 100+ quarantine flows |
| **Schema Coupling** | Source schema changes forced quarantine schema updates |
| **Visibility** | No unified view of failures; must query each table individually |
| **Naming Conflicts** | Risk of naming collisions or confusion with similar table names |
| **Operational Complexity** | Higher cognitive load: "Which quarantine table am I querying?" |
| **Storage Efficiency** | Duplicated primary key columns and metadata across many tables |

---

## Architecture Overview

The quarantine table workflow consists of three main phases across **two separate pipelines** (Bronze and Silver) to avoid DLT cyclic dependency issues:

```
BRONZE PIPELINE                                                         SILVER PIPELINE
─────────────────────────────────────────────────────────────-----------------------------

Raw Data ──┐
                ├──→  CDC Merge ──────→ Bronze Table
                |   (Quarantine Ready)    (Upsert)
                |                         [with reprocessing_id] ──→ [Transformations Applied]
                │                                                           │
Quarantine ─────┤                                                       ┌───▼────┐
(Replay)                                               error_details                  error_details is
                                                          is NULL       │        |      NOT NULL
                                                                    ┌───┴─┐   ┌──┴───┐
                                                                    │PASS │   │FAIL  │
                                                                    └─────┘   └──────┘
                                                                       │          │
                                                                       ▼          ▼
                                                               Silver Table    Quarantine
                                                                and update 
                                                              quarantine status
                
               
```

**Key Insight**: By separating the merge operation (Bronze) from the quarantine updates (Silver), we break the DLT cyclic dependency that occurs when a pipeline both consumes from and writes to the same table.

### Phase Overview

**Phase 1: Initial Processing (Silver Pipeline)**
- Raw data → Bronze Table
- Transformations applied
- Failures → Capture to Quarantine Table with `error_details`and `recovery_status` = "failed"

**Phase 2: Manual Fix (Manual Intervention)**
- Data engineers review quarantine records
- Apply fixes directly to quarantine table
- when ready for replay set `recovery_status` = "ready"

**Phase 3: Replay & Merge (Bronze Pipeline)**
- if quarantine table exists -> Quarantine ready records → set  Update `error_details` to null (to capture new error else if transformations are successfull merge it with silver later) -> Bronze CDC Merge
- merge raw data as well

**Phase 4: Quarantine Update (Silver Pipeline)**
- Successful records → Update Silver Table, merge with quarantine table on`reprocessing_id` and update "success" recovery_status
- Failed records again → Update Quarantine table with new error, keep `reprocessing_id`
- New failuree -> create new `reprocessing_id` and insert in quarantine table


---

## How Corrupted Data is Captured

### 1. Corruption Detection

Data corruption is detected at the **silver layer** during transformation and validation processing.

**Trigger Points:**
- **Transformation Errors**: Any exception raised during transformer execution
- **Validation Failures**: When data fails business logic validations
- **Type Conversion Failures**: Invalid data type conversions
- **Null/Not-Null Violations**: When required fields are null

### 2. Error Capture Mechanism
Initially all the tables in silver and bronze layer has error_details, recovery_status and last_modified time.
When a transformation fails, the system creates an error data to be appened in the error_details in silver pipeline before it is merged with silver.

```python
# In the transformer pipeline
try:
    transformed_data = apply_transformations(data)
except Exception as e:
    # Capture error details
    err = build_error_dict(
                    error_code="GEOCODE_ERROR",
                    transformer="TrimPhoneTransformer",
                    field=col_name,
                    error_message=str(e),
                    exception=e,
                )
    return {"value": value, "errors": [err]}

```
this error data is appended in the error_details column.
Once all the transformations have been completed, this transformed data is merged with silver table which has a check error_details is NULL hence filtering the error causing data.

One more merge with quarantine table is done with a condition error_details is not null. Further conditions are covered in the recovery and replay part of documentation.

### 3. Quarantine Table Creation

**NEW ARCHITECTURE**: Instead of creating one quarantine table per source table, we now use a single generic quarantine table for all pipelines:

```
ctl_<env>_silver.system.quarantine_records
```

**Example:**
```
ctl_dev_silver.system.quarantine_records
```

> ⚠️ **Important**: All quarantined records from all tables now go to this single generic table in the system schema.

---

## Quarantine Table Structure

### Schema Definition: New vs Old Approaches

#### ⭐ NEW APPROACH (Current): Universal Schema-Agnostic Design

The generic quarantine table uses a **schema-agnostic approach with JSON serialization**:

```
Generic Quarantine Table Schema (NEW):
├── source_table (STRING, NOT NULL)      # Which table the record came from
├── source_catalog (STRING)              # Source catalog name
├── source_schema (STRING)               # Source schema name
├── record_data (STRING, NOT NULL)       # JSON-serialized original record ⭐ NEW
├── error_details (ARRAY<STRUCT<...>>)   # Error details array
├── recovery_status (STRING)             # READY, FIXING, REPROCESSING, SUCCESS, FAILED
├── reprocessing_id (STRING)             # Surrogate key for tracking replay attempts
├── last_modified_time (TIMESTAMP)       # For CDC merge sequencing
├── pipeline_name (STRING)               # Pipeline name for observability ⭐ NEW
├── job_run_id (STRING)                  # Databricks job run ID ⭐ NEW
├── pipeline_id (STRING)                 # DLT pipeline ID ⭐ NEW
└── environment (STRING)                 # dev/stg/prod ⭐ NEW

PRIMARY KEY: (source_table, reprocessing_id)
```

**Key Differences from Old Approach:**
- `record_data`: NEW - JSON string storing original columns (no schema coupling)
- `source_table`, `source_catalog`, `source_schema`: NEW - Replaces implicit table naming
- `pipeline_name`, `job_run_id`, `pipeline_id`, `environment`: NEW - Observability columns

#### 🔴 OLD APPROACH (Legacy): Table-Specific Schema Design

Old approach had ONE table per source with matching columns:

```
Per-Table Quarantine Schema (OLD - DEPRECATED):
├── [All original source columns] (id, name, email, phone, ...)
├── error_details (ARRAY<STRUCT<...>>)   # Error details array
├── recovery_status (STRING)             # READY, FIXING, REPROCESSING, SUCCESS, FAILED
├── reprocessing_id (STRING)             # Surrogate key for tracking replay attempts
└── last_modified_time (TIMESTAMP)       # For CDC merge sequencing

PRIMARY KEY: (id)  # or whatever source table's primary key was
```

**Limitations of Old Approach:**
- Schema columns duplicated in every quarantine table
- If source table schema changed, quarantine table schema must change too
- No centralized observability across tables
- Separate table per source = more management overhead

#### Side-by-Side Schema Comparison

**NEW - Single Universal Table (RECOMMENDED):**
```sql
CREATE TABLE ctl_dev_silver.system.quarantine_records (
  source_table STRING,
  record_data STRING,  -- JSON blob, survives schema changes
  error_details ARRAY<STRUCT<error_code: STRING, field: STRING, error_message: STRING>>,
  recovery_status STRING,
  reprocessing_id STRING,
  last_modified_time TIMESTAMP,
  pipeline_name STRING,
  environment STRING
);
```

**OLD - Per-Table Quarantine (DEPRECATED):**
```sql
-- One of these per source table:
CREATE TABLE ctl_dev_silver.chimeradb.callers_quarantine (
  id BIGINT,
  name STRING,
  email STRING,
  phone STRING,
  created_at TIMESTAMP,
  updated_at TIMESTAMP,
  -- ... plus all other callers columns ...
  error_details ARRAY<STRUCT<error_code: STRING, field: STRING, error_message: STRING>>,
  recovery_status STRING,
  reprocessing_id STRING,
  last_modified_time TIMESTAMP
);

CREATE TABLE ctl_dev_silver.chimeradb.counselors_quarantine (
  id BIGINT,
  name STRING,
  department_id INT,
  title STRING,
  -- ... plus all other counselors columns ...
  error_details ARRAY<STRUCT<error_code: STRING, field: STRING, error_message: STRING>>,
  recovery_status STRING,
  reprocessing_id STRING,
  last_modified_time TIMESTAMP
);
```

### Schema Definition

```
Generic Quarantine Table Schema:
├── source_table (STRING, NOT NULL)      # Which table the record came from
├── source_catalog (STRING)              # Source catalog name
├── source_schema (STRING)               # Source schema name
├── record_data (STRING, NOT NULL)       # JSON-serialized original record
├── error_details (ARRAY<STRUCT<...>>)   # Error details array
├── recovery_status (STRING)             # READY, FIXING, REPROCESSING, SUCCESS, FAILED
├── reprocessing_id (STRING)             # Surrogate key for tracking replay attempts
├── last_modified_time (TIMESTAMP)       # For CDC merge sequencing
├── pipeline_name (STRING)               # Pipeline name for observability
├── job_run_id (STRING)                  # Databricks job run ID
├── pipeline_id (STRING)                 # DLT pipeline ID
└── environment (STRING)                 # dev/stg/prod

PRIMARY KEY: (source_table, reprocessing_id)
```

**Example Record:**
```json
{
  "source_table": "callers",
  "source_catalog": "ctl_dev_silver", 
  "source_schema": "chimeradb",
  "record_data": "{\"id\": 123, \"name\": \"John Doe\", \"phone\": \"invalid\"}",
  "error_details": [{"error_code": "PHONE_VALIDATION_ERROR", "field": "phone", "error_message": "Invalid phone format"}],
  "recovery_status": "failed",
  "reprocessing_id": "550e8400-e29b-41d4-a716-446655440000",
  "pipeline_name": "callers_silver_pipeline",
  "environment": "dev"
}
```

### Common Operations: Old vs New Approach

#### Operation 1: Find Failed Records for a Specific Table

**NEW APPROACH (Recommended):**
```sql
-- Simple, unified query
SELECT 
    reprocessing_id,
    from_json(record_data, 'STRUCT<id: BIGINT, name: STRING, email: STRING>') as parsed_record,
    error_details[0].error_message as first_error,
    last_modified_time
FROM ctl_dev_silver.system.quarantine_records
WHERE source_table = 'callers'
  AND recovery_status = 'failed'
ORDER BY last_modified_time DESC;
```

**OLD APPROACH (Deprecated):**
```sql
-- Had to know exact table name and structure
SELECT 
    reprocessing_id,
    id, name, email, phone, created_at, updated_at,
    error_details[0].error_message as first_error,
    last_modified_time
FROM ctl_dev_silver.chimeradb.callers_quarantine
WHERE recovery_status = 'failed'
ORDER BY last_modified_time DESC;
```

#### Operation 2: Get Failure Summary Across All Tables

**NEW APPROACH (Recommended):**
```sql
-- One simple query shows everything
SELECT 
    source_table,
    COUNT(*) as failed_count,
    COUNT(DISTINCT error_details[0].error_code) as unique_errors,
    MAX(last_modified_time) as last_failure
FROM ctl_dev_silver.system.quarantine_records
WHERE recovery_status = 'failed'
  AND environment = 'dev'
GROUP BY source_table
ORDER BY failed_count DESC;
```

**OLD APPROACH (Deprecated):**
```sql
-- Required UNION of potentially many tables
SELECT 'callers' as source_table, COUNT(*) as failed_count 
FROM ctl_dev_silver.chimeradb.callers_quarantine WHERE recovery_status = 'failed'
UNION ALL
SELECT 'counselors' as source_table, COUNT(*) as failed_count 
FROM ctl_dev_silver.chimeradb.counselors_quarantine WHERE recovery_status = 'failed'
UNION ALL
SELECT 'services' as source_table, COUNT(*) as failed_count 
FROM ctl_dev_silver.chimeradb.services_quarantine WHERE recovery_status = 'failed'
-- ... repeat for each table
ORDER BY failed_count DESC;
```

#### Operation 3: Extract and Parse Record Data

**NEW APPROACH (Recommended):**
```sql
-- Extract nested field from JSON record_data
SELECT 
    source_table,
    reprocessing_id,
    json_extract(record_data, '$.id') as record_id,
    json_extract(record_data, '$.name') as record_name,
    error_details[0].error_message as error
FROM ctl_dev_silver.system.quarantine_records
WHERE source_table = 'callers'
  AND recovery_status = 'failed'
LIMIT 10;
```

**OLD APPROACH (Deprecated):**
```sql
-- Direct column access (no JSON extraction needed)
SELECT 
    id as record_id,
    name as record_name,
    error_details[0].error_message as error
FROM ctl_dev_silver.chimeradb.callers_quarantine
WHERE recovery_status = 'failed'
LIMIT 10;
```

#### Operation 4: Manual Fix - Update Records

**NEW APPROACH (Recommended):**
```sql
-- Parse record_data, modify it, and replace
UPDATE ctl_dev_silver.system.quarantine_records
SET 
    record_data = to_json(
        struct(
            123 as id,
            'John Doe' as name,
            'john.doe@company.com' as email,  -- FIXED EMAIL
            json_extract(record_data, '$.phone') as phone
        )
    ),
    error_details = NULL,
    recovery_status = 'fixing'
WHERE source_table = 'callers'
  AND reprocessing_id = '550e8400-e29b-41d4-a716-446655440000';
```

**OLD APPROACH (Deprecated):**
```sql
-- Direct column updates
UPDATE ctl_dev_silver.chimeradb.callers_quarantine
SET 
    email = 'john.doe@company.com',  -- FIXED EMAIL
    error_details = NULL,
    recovery_status = 'fixing'
WHERE id = 123;
```

#### Operation 5: Check Recovery Status by Environment and Time

**NEW APPROACH (Recommended):**
```sql
-- Centralized query with environment context
SELECT 
    source_table,
    recovery_status,
    environment,
    COUNT(*) as count,
    MIN(last_modified_time) as earliest,
    MAX(last_modified_time) as latest
FROM ctl_dev_silver.system.quarantine_records
WHERE environment = 'dev'
  AND last_modified_time >= DATE_SUB(CURRENT_DATE(), 7)
GROUP BY source_table, recovery_status, environment
ORDER BY latest DESC;
```

**OLD APPROACH (Deprecated):**
```sql
-- Separate queries for each table per environment
SELECT 
    recovery_status,
    COUNT(*) as count,
    MIN(last_modified_time) as earliest,
    MAX(last_modified_time) as latest
FROM ctl_dev_silver.chimeradb.callers_quarantine
WHERE last_modified_time >= DATE_SUB(CURRENT_DATE(), 7)
GROUP BY recovery_status;
-- ... repeat for each table
```

#### Operation 6: Audit Trail - Track Reprocessing Attempts

**NEW APPROACH (Recommended):**
```sql
-- See complete journey with pipeline context
SELECT 
    source_table,
    reprocessing_id,
    recovery_status,
    error_details,
    pipeline_name,
    job_run_id,
    environment,
    last_modified_time
FROM ctl_dev_silver.system.quarantine_records
WHERE reprocessing_id = '550e8400-e29b-41d4-a716-446655440000'
ORDER BY last_modified_time;
```

**OLD APPROACH (Deprecated):**
```sql
-- Could only see current state, no multi-version history
SELECT 
    id,
    recovery_status,
    error_details,
    last_modified_time
FROM ctl_dev_silver.chimeradb.callers_quarantine
WHERE id = 123;
```

### Reprocessing ID (Surrogate Key)

The `reprocessing_id` is a **unique identifier** that tracks a record's journey through the retry lifecycle:

- **First failure**: `reprocessing_id = UUID_1`generated, error captured
- **Manual fix applied**: `error_details = NULL`, awaiting replay
- **consecutive failure attempt**: `reprocessing_id` retained update the error_details, record replayed
- **Reprocessing succeeds**: Record merged to Silver table,drop `reprocessing_id`

```
Example Journey of Single Record
─────────────────────────────────

Initial Data:     id=EMP123, email='john@invalid', reprocessing_id=NULL, error_details=NULL
                        ↓
First Transform:  email validation fails
                        ↓
Captured:         error_details='Invalid email format', reprocessing_id=UUID_ABC123 (quarantine table)
                        ↓
Manual Fix:       email corrected to 'john@company.com', error_details=NULL
                        ↓
Replay:           reprocessing_id=UUID_ABC123
                        ↓
         ┌────────────────┬
         │                │                
         ▼                ▼                
    Succeeds        Fails Again
    to Silver       Same UUID_ABC123  
```

### Row Lifecycle with Status Tracking

```
Status: failed (initial capture)
├─ Record fails transformation
├─ error_details populated with stack trace
├─ reprocessing_id = generate new one (quarantine table)
└─ Awaiting manual intervention

    ↓

Status: fixing (after manual fix applied)
├─ Data engineer corrects the erroneous field(s)
├─ error_details = NULL (cleared for replay)
├─ last_modified time updated
└─ Ready for queuing to replay workflow

    ↓

Status: reprocessing (during replay)
    BRONZE PIPELINE
├─ Record selected for replay
├─ reprocessing_id = NEW_UUID generated (first replay) OR existing (retry)
├─ Sent through quarantine_ready_view
├─ CDC merge to Bronze happens (both raw_data and quarantine ready data)
    SILVER PIPELINE
└─ transformations applied to the data

                ↓

         ┌──────────────────────┬──────────────────────┐
         │                      │                      │
         ▼                      ▼                      ▼

    SUCCESS                FAILED               FAILED_NEW
    (Successful)           (Retry)              (Different Data Error)
         │                      │                      │
         ▼                      ▼                      ▼

Status: SUCCESS          Status: FAILED          Status: FAILED
├─ No error_details      ├─ error_details        ├─ error_details updated
├─ reprocessing_id       │   updated with        │   with new error
│   persisted            │   new error           ├─ reprocessing_id generated
├─ Merged to Silver      ├─ Same reprocessing_id └─ Awaiting re-fix 
├─ update quarantine     └─ Waiting for fix
|  table status
└─ End of lifecycle                               
                         
```

### Three Failure/Success Scenarios

The quarantine merge logic (in Silver pipeline) distinguishes between three distinct scenarios using `reprocessing_id` and `error_details`:

#### Scenario 1: New Failure (Insert)

**Condition**: `reprocessing_id IS NULL` AND `error_details IS NOT NULL`

**What it means**: A record failed transformation for the first time (never been replayed)

**Action**:
- Generate new surrogate key (`reprocessing_id = UUID`)
- Insert record as NEW row with status = "FAILED"
- `error_count = 1`
- `reprocessing_attempt = 1`

**SQL Logic**:
```sql
INSERT INTO quarantine_tracking
WHERE reprocessing_id IS NULL 
  AND error_details IS NOT NULL
VALUES (
    existing_id,
    ...,
    reprocessing_id = NEW_UUID(),  -- Generate new surrogate key
    error_count = 1,
    reprocessing_attempt = 1,
    status = 'FAILED'
);
```

**Example**:
```
Record EMP123 fails "Invalid email" validation (never been retried before)
reprocessing_id: NULL → NEW_UUID_XYZ (generated)
error_details: "Invalid email format"
error_count: 1
status: FAILED
```

---

#### Scenario 2: Successful Recovery (Update) ✅

**Condition**: `reprocessing_id IS NOT NULL` AND `error_details IS NULL`

**What it means**: A previously failed record has been manually fixed and successfully replayed

**Action**:
- MATCH on existing `reprocessing_id`
- UPDATE status to "SUCCESS"
- Clear all error metadata
- Record is logically "recovered"

**SQL Logic**:
```sql
UPDATE quarantine_tracking
WHERE reprocessing_id IS NOT NULL 
  AND error_details IS NULL
SET status = 'SUCCESS',
    error_count = NULL,
    last_modified_time = current_timestamp()
WHERE it_matches_my_reprocessing_id;
```

**Example**:
```
Record EMP123 with reprocessing_id=UUID_XYZ:
├─ Was fixed: email = 'john@company.com'
├─ Re-transformed: passed all validations
├─ error_details cleared to NULL
└─ Result: status changed to 'SUCCESS', removed from quarantine

reprocessing_id: UUID_XYZ (same)
error_details: NULL (cleared)
error_count: NULL
status: SUCCESS
```

---

#### Scenario 3: Repeated Failure (Upsert)

**Condition**: `reprocessing_id IS NOT NULL` AND `error_details IS NOT NULL`

**What it means**: A record was replayed but failed again with a (potentially different) error

**Action**:
- MATCH on same `reprocessing_id` (existing surrogate key)
- UPDATE the record with NEW error details
- Increment `error_count` and `reprocessing_attempt`
- Keep record in quarantine for further investigation
- RETAIN the original `reprocessing_id` for tracking continuity

**SQL Logic**:
```sql
UPDATE quarantine_tracking
WHERE reprocessing_id IS NOT NULL 
  AND error_details IS NOT NULL
SET error_details = NEW_ERROR,
    error_count = error_count + 1,
    reprocessing_attempt = reprocessing_attempt + 1,
    status = 'FAILED',
    last_modified_time = current_timestamp()
WHERE reprocessing_id = EXISTING_UUID;
```

**Example**:
```
Record EMP123 with reprocessing_id=UUID_XYZ:
├─ First attempt: Fixed email → Passed
├─ Second attempt: Salary validation failed
├─ New error: "Salary must be > 0"
└─ Result: Updated with new error, same UUID, error_count=2

reprocessing_id: UUID_XYZ (SAME - retained)
error_details: "Salary must be > 0" (NEW error)
error_count: 2 (incremented)
reprocessing_attempt: 2 (incremented)
status: FAILED
```

---

### Why Separate reprocessing_id Matters

The `reprocessing_id` serves as a **tracking thread** through the entire recovery lifecycle:

```
DIAMOND SCENARIO PREVENTED

Without reprocessing_id:
EMP123 fails → Quarantine (UUID_ABC) → Manual fix
                ↓
EMP123 fails again → Quarantine (NEW_UUID_DEF?) 
                → Can't tell if it's same record or different failure

With reprocessing_id:
EMP123 fails → Quarantine (UUID_ABC) → Manual fix
                ↓
EMP123 fails again → Quarantine (SAME UUID_ABC)
                → Clear tracking that it's the SAME record, attempt #2
```

This enables:
- **Audit trail**: Complete history of all retry attempts
- **Smart routing**: Distinguish new failures from retry failures  
- **Upsert logic**: Know whether to INSERT new row vs UPDATE existing
- **Accountability**: Track exactly which fixes were applied and when

---

## Manual Data Fix Process

### Step 1: Identify Records in Quarantine

**Query to find quarantined records:**

```sql
SELECT 
    source_table,
    from_json(record_data, 'STRUCT<id: BIGINT, name: STRING, email: STRING>') as parsed_record,
    error_details,
    recovery_status,
    reprocessing_id,
    last_modified_time,
    pipeline_name,
    environment
FROM ctl_dev_silver.system.quarantine_records
WHERE recovery_status = 'failed'
  AND source_table = 'employees'  -- Filter by specific table if needed
ORDER BY last_modified_time DESC
LIMIT 100;
```

**To inspect the JSON record data:**
```sql
SELECT 
    source_table,
    record_data,
    json_extract(record_data, '$.name') as name,
    json_extract(record_data, '$.email') as email,
    error_details[0].error_message as first_error
FROM ctl_dev_silver.system.quarantine_records
WHERE recovery_status = 'failed';
```

### Step 2: Analyze the Error

**Common Error Patterns:**

#### Example 1: Invalid Email Format
```
Error: Invalid email format: "john.doe@invalid"
Affected Field: email
Action: Correct to valid format "john.doe@company.com"
```

#### Example 2: Department ID Not Found
```
Error: Foreign key violation: department_id=999 not found in dim_department
Affected Field: department_id
Action: Verify correct department_id or create missing dimension record
```

#### Example 3: Type Conversion Failure
```
Error: Cannot convert "ABC123" to INT
Affected Field: salary
Action: Correct to valid numeric value "75000"
```

## Data Replay and Recovery

### Two-Pipeline Architecture (Avoiding DLT Cyclic Dependencies)

To prevent DLT cyclic dependency issues, the quarantine replay process is split across **two separate pipelines**:

```
SILVER PIPELINE                      BRONZE PIPELINE
─────────────────                    ─────────────────

1. Bronze Table
   ↓
2. Apply Transformations
   ├─ Success → Silver Table
   └─ Failure → Quarantine (WITH error_details)

3. Quarantine Table
   (Stores failed records)
   
                                     4. Quarantine Ready View
                                        (BRONZE PIPELINE reads from Silver where recovery_status = "ready")
                                        ├─ set: error_details IS NULL
                                        ├─ set: recovery_status = "reprocessing"
                                        └─ Outputs: ready-to-merge format
                                        ↓
                                     5. CDC Merge to Bronze Table
                                        ├─ Matches on PK
                                        ├─ Uses reprocessing_id for logic
                                        └─ Upserts records back to Bronze
                                        ↓
6. Silver Pipeline reads updated
   Bronze table with merged data
   ↓
7. Apply Transformations again
   ├─ Success → Silver Table
   │   └─ Quarantine Update: reprocessing_id→NOT NULL,
   │       error_details→NULL, status→SUCCESS
   └─ Failure → Quarantine
       └─ Quarantine Update: Keep reprocessing_id,
           error_details→NEW_ERROR,
           status→FAILED
```

**Why This Works:**
- ✅ Silver pipeline: Reads Bronze → Writes to Quarantine (separate tables)
- ✅ Bronze pipeline: Reads Quarantine → Writes to Bronze (one-way flow)
- ✅ No cycles: Each pipeline has clear input/output boundaries

### Phase 1: Setting Up the Quarantine Ready View

The **Quarantine Ready View** prepares quarantined records for re-processing:

```python
# Location: StreamingTableBuilder.register_quarantine_ready_view()
# Runs in: BRONZE PIPELINE

# The view:
# 1. Selects records from Silver quarantine table with recovery_status = 'ready'
# 2. Drops quarantine-specific tracking columns
# 3. Restores original schema to match Bronze table
# 4. Prepares data for CDC merge into Bronze table
```


### Phase 2: CDC Merge to Bronze Table

**Bronze Pipeline Step**: Ready quarantine records are merged back to Bronze

**Why Bronze?**
- Quarantine exists in Silver catalog
- CDC merge updates Bronze table
- Silver pipeline then picks up updated Bronze records
- Breaks the cycle: Bronze → Silver → Quarantine → Bronze (not a loop, sequential)

### Phase 3: Replay Through Silver Transformations

**Silver Pipeline Step**: Updated Bronze records are re-processed

```python
# Transformers are applied in sequence
for transformer in transformers:
    try:
        # Read updated bronze table
        records = bronze_table.read()
        transformed = transformer.transform(records)
        # If successful, proceed to next transformer
    except Exception as e:
        # If fails again: reprocessing_id retained, error updated
        new_error = f"{e} (Replay Attempt #{reprocessing_attempt})"
        update_quarantine(id, new_error)
```

---

## Implementation Details

> 🆕 **NOTE**: This section describes the **NEW universal quarantine table approach** (current). For the legacy per-table approach, see [Legacy Approach](#legacy-approach-table-specific-quarantine-old-architecture).

### Code Flow: `MergeLoader.build_and_register()` - Bronze & Silver Pipeline Split with Universal Quarantine

The `MergeLoader` handles both replay flow (Bronze pipeline) and main processing flow (Silver pipeline) using the universal quarantine table:

```python
class MergeLoader(BaseLoader):
    def build_and_register(self, reader, transformer, quarantine_name):
        
        # BRONZE PIPELINE - REPLAY FLOW
        # ══════════════════════════════════════════════════════════════
        # Step 1: Validate quarantine table exists (in Silver catalog)
        quarantine_table_exists = _table_exists_sql(spark, target_q_table)
        
        if quarantine_table_exists:
            # Step 2: Create quarantine ready view (reads from Silver)
            full_replay_view_name = f"{self.config.table}_quarantine_ready_view"
            StreamingTableBuilder.register_quarantine_ready_view(
                config=self.config,
                transformer=transformer,
                view_name=full_replay_view_name,
                q_table_override=target_q_table,
            )
            
            # Step 3: Register CDC replay flow to BRONZE table
            # This merges quarantine-ready records back to Bronze
            # Avoids cycle because:
            #  - Input: Silver Quarantine (from Silver pipeline failures)
            #  - Output: Bronze Table
            #  - Result: Fresh Bronze records for Silver pipeline to re-process
            StreamingTableBuilder.register_cdc_flow(
                target=target_table,  # Bronze table
                source=full_replay_view_name,
                primary_keys=self.config.primary_keys,
                sequence_by=["last_modified_time"],
                flow_name=f"{self.config.table}_replay_flow",
                layer="bronze"  # Explicitly Bronze layer
            )
        
        # SILVER PIPELINE - MAIN PROCESSING FLOW
        # ══════════════════════════════════════════════════════════════
        
        # Step 4: Register main pipeline flow (transforms Bronze → Silver)
        StreamingTableBuilder.register_view(
            self.config, reader, transformer, full_view_name
        )
        
        # Step 5: Register CDC flow for main processing (Bronze → Silver)
        StreamingTableBuilder.register_cdc_flow(
            target=target_table,
            source=full_view_name,
            primary_keys=self.config.primary_keys,
            sequence_by=["last_modified_time"],
            # No layer specified = Silver layer (default)
        )
```

**Pipeline Sequencing:**
```
Iteration N:
  BRONZE PIPELINE (Replay)
    ├─ Read: quarantine_ready_view (from Silver quarantine)
    ├─ Merge: → Bronze table
    └─ ✓ Complete
    
  SILVER PIPELINE (Main)
    ├─ Read: Bronze table (now with replayed data)
    ├─ Transform: Apply business logic
    ├─ Split:
    │  ├─ Success → Merge to Silver table
    │  └─ Failure → Insert to Silver quarantine
    ├─ Update: Silver quarantine with 3-scenario logic
    └─ ✓ Complete

Iteration N+1:
  BRONZE PIPELINE (Replay again)
    └─ [if new replays are marked ready]
```

### Catalog Architecture (NEW - Universal Quarantine)

> ⭐ **Current Approach**: The catalog now uses a single universal quarantine table in the `system` schema.

```
Bronze Catalog (ctl_external_contractors_v4c)
└── chimeradb
    ├── employee (raw data)
    ├── department (raw data)
    └── [other bronze tables]

Silver Catalog (ctl_external_contractors_v4c_silver)
├── chimeradb
│   ├── employee (cleaned/validated)
│   ├── department (cleaned/validated)
│   └── [other silver tables]
└── system (NEW - Universal Quarantine)
    ├── quarantine_records (all errors from all tables)
    └── [other system tables]
```

**Comparison with Old Approach** (shown below for reference):
```
OLD - Per-Table Quarantine (DEPRECATED):
Silver Catalog (ctl_external_contractors_v4c_silver)
└── chimeradb
    ├── employee (cleaned/validated)
    ├── employee_quarantine (OLD: per-table quarantine)
    ├── employee_quarantine_ready_view (OLD: per-table replay view)
    ├── department (cleaned/validated)
    ├── department_quarantine (OLD: per-table quarantine)
    └── [other silver tables + per-table quarantines]
```

**Key Improvements in NEW Approach:**
- ✅ Single `system.quarantine_records` table (not many per-table tables)
- ✅ Centralized location (`system` schema) for operational metadata
- ✅ Scalable to any number of source tables
- ✅ Simpler schema management

### Quarantine Table Check Logic (Universal Approach)

The new universal approach checks for the existence of the generic quarantine table:

```python
def _table_exists_sql(spark: SparkSession, fqtn: str) -> bool:
    """
    Check if the UNIVERSAL quarantine table exists in the silver catalog.
    
    NEW APPROACH: Checks for {catalog}.system.quarantine_records
    OLD APPROACH: Checked for per-table tables like {catalog}.{schema}.{table}_quarantine
    
    CRITICAL: Always checks in silver catalog, not input catalog.
    """
    fqtn = fqtn.strip()
    
    # NEW: Check in system schema for universal quarantine table
    silver_catalog = "ctl_external_contractors_v4c_silver"
    schema = "system"
    table = "quarantine_records"  # Always the same name
    
    logger.info(
        f"Checking UNIVERSAL quarantine table: catalog={silver_catalog}, "
        f"schema={schema}, table={table}"
    )

    # Try SHOW TABLES first (most reliable for UC tables)
    try:
        rows = spark.sql(
            f"SHOW TABLES IN {silver_catalog}.{schema} LIKE '{table}'"
        ).collect()
        exists = len(rows) > 0
        logger.info(f"SHOW TABLES result: {table} exists={exists}")
        return exists
        
    except Exception as show_tables_error:
        logger.warning(
            f"SHOW TABLES check failed for {table}: {str(show_tables_error)}"
        )
        
        # Fallback: DESCRIBE TABLE with silver catalog
        try:
            silver_fqtn = f"{silver_catalog}.{schema}.{table}"
            spark.sql(f"DESCRIBE TABLE {silver_fqtn}").limit(1).collect()
            logger.info(f"DESCRIBE TABLE found: {silver_fqtn}")
            return True
            
        except Exception as describe_error:
            error_msg = (
                f"Quarantine table check failed. "
                f"SHOW TABLES error: {str(show_tables_error)}. "
                f"DESCRIBE error: {str(describe_error)}"
            )
            logger.error(error_msg)
            return False
```

#### Comparison: Old vs New Check Logic

**OLD (Per-Table) Logic:**
```python
# OLD: Checked for specific table-based quarantine tables
silver_catalog = "ctl_external_contractors_v4c_silver"
schema = "chimeradb"
table = "callers_quarantine"  # Different per source table

# Would need to check many tables:
# callers_quarantine, counselors_quarantine, services_quarantine, ...
```

**NEW (Universal) Logic:**
```python
# NEW: Checks for ONE universal table in system schema
silver_catalog = "ctl_external_contractors_v4c_silver"
schema = "system"
table = "quarantine_records"  # Always the same!

# One check covers all tables
```
    
    try:
        # Method 1: SHOW TABLES
        rows = spark.sql(
            f"SHOW TABLES IN {silver_catalog}.{schema} LIKE '{table}'"
        ).collect()
        return len(rows) > 0
        
    except Exception as show_error:
        # Fallback: DESCRIBE TABLE
        try:
            silver_fqtn = f"{silver_catalog}.{schema}.{table}"
            spark.sql(f"DESCRIBE TABLE {silver_fqtn}").limit(1).collect()
            return True
        except Exception:
            raise RuntimeError(
                f"Quarantine table not found: {silver_fqtn}"
            )
```

---

## Migration Guide: From Table-Specific to Universal Quarantine (New vs Old)

### Overview

If you have pipelines using the **old per-table quarantine approach**, this section explains how the new universal quarantine table works and how to transition.

### Key Differences: Implementation Perspective

#### Old Implementation: Per-Table Quarantine
```python
# OLD CODE (Deprecated)
class MergeLoader(BaseLoader):
    def build_and_register(self, reader, transformer):
        # Created one quarantine table per source table
        target_q_table = f"{catalog}.{schema}.{table}_quarantine"
        
        # Registered separate flow for each quarantine table
        StreamingTableBuilder.register_cdc_flow(
            target=target_q_table,  # Different for each table
            source=f"{table}_view",
            condition="error_details IS NOT NULL",
        )
```

#### New Implementation: Universal Quarantine
```python
# NEW CODE (Recommended)
class MergeLoader(BaseLoader):
    def build_and_register(self, reader, transformer):
        # Use ONE universal quarantine table for all sources
        generic_quarantine_table = f"{catalog}.system.quarantine_records"
        
        # One merged flow that handles all tables
        StreamingTableBuilder.quarantine_merge_flow(
            generic_quarantine_table=generic_quarantine_table,
            source=f"{table}_view",
            config=self.config,
            condition="error_details IS NOT NULL",
        )
```

### Data Migration: How to Transition

#### Step 1: Create Universal Quarantine Table (One-Time Setup)

```sql
-- Only created once per environment
CREATE TABLE IF NOT EXISTS ctl_dev_silver.system.quarantine_records (
  source_table STRING NOT NULL,
  source_catalog STRING,
  source_schema STRING,
  record_data STRING NOT NULL,
  error_details ARRAY<STRUCT<
    error_code: STRING,
    field: STRING,
    error_message: STRING,
    exception: STRING
  >>,
  recovery_status STRING,
  reprocessing_id STRING,
  last_modified_time TIMESTAMP,
  pipeline_name STRING,
  job_run_id STRING,
  pipeline_id STRING,
  environment STRING
);
```

#### Step 2: Migrate Existing Quarantine Data (Optional)

If you have existing data in old per-table quarantine tables and want to preserve it:

```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import to_json, struct, col, lit, current_timestamp, expr

spark = SparkSession.getActiveSession()

# List of old quarantine tables to migrate
MIGRATION_CONFIG = [
    {
        "old_table": "ctl_dev_silver.chimeradb.callers_quarantine",
        "source_table": "callers",
        "columns": ["id", "name", "email", "phone", "created_at"]
    },
    {
        "old_table": "ctl_dev_silver.chimeradb.counselors_quarantine",
        "source_table": "counselors",
        "columns": ["id", "name", "department_id", "title"]
    }
]

# Migrate from old per-table to new universal approach
for config in MIGRATION_CONFIG:
    # Read old quarantine table
    old_df = spark.table(config["old_table"])
    
    # Quarantine-specific columns to preserve
    q_cols = ["error_details", "recovery_status", "reprocessing_id", "last_modified_time"]
    
    # Record columns (drop quarantine-specific)
    record_cols = [c for c in old_df.columns if c not in q_cols]
    
    # Serialize record data as JSON
    record_struct = struct(*[col(c) for c in record_cols])
    
    new_df = old_df.withColumn(
        "record_data", 
        to_json(record_struct)
    ).withColumn(
        "source_table",
        lit(config["source_table"])
    ).withColumn(
        "source_catalog",
        lit("ctl_dev_silver")
    ).withColumn(
        "source_schema",
        lit("chimeradb")
    ).withColumn(
        "pipeline_name",
        lit(f"{config['source_table']}_silver_pipeline")
    ).withColumn(
        "environment",
        lit("dev")
    ).select(
        "source_table",
        "source_catalog",
        "source_schema",
        "record_data",
        "error_details",
        "recovery_status",
        "reprocessing_id",
        "last_modified_time",
        "pipeline_name",
        "environment"
    )
    
    # Append to universal quarantine table
    new_df.write.mode("append").insertInto(
        "ctl_dev_silver.system.quarantine_records"
    )
    
    print(f"Migrated {new_df.count()} records from {config['old_table']}")
```

#### Step 3: Update Pipeline Code

Your pipeline code **automatically** uses the new approach if you're using current MergeLoader.

**No manual code changes needed** - just deploy and the framework will use the universal quarantine table.

### Compatibility: What Stays the Same

✅ **Unchanged Behavior:**
- `error_details` column structure and semantics
- `recovery_status` values (failed, fixing, ready, reprocessing, success)
- `reprocessing_id` tracking mechanism
- Manual fix process (update record, set recovery_status to ready)
- Replay flow mechanics
- Three-scenario merge logic (insert new / update successful / update failed)

### Compatibility: What Changes

🔄 **Changed Elements:**

| Aspect | Old | New | Impact |
|--------|-----|-----|--------|
| **Table Name** | `{schema}.{table}_quarantine` | `system.quarantine_records` | Use WHERE clause instead of table name |
| **Record Columns** | Direct columns (id, name, ...) | JSON `record_data` | Extract with `json_extract()` or `from_json()` |
| **Discovery** | Know table name | Query single table | Single source of truth |
| **Column Count** | Many (source + quarantine cols) | Fixed (14 columns) | Simpler schema |
| **Schema Changes** | Affects quarantine table | No effect | Source schema changes don't require quarantine updates |

### Backward Compatibility: If You Still Have Old Tables

Old per-table quarantine tables **continue to work**, but new failures go to the universal table.

**Recommendation:** 
1. Migrate old data using the script above
2. Switch pipelines to use new approach
3. Archive old quarantine tables for historical reference
4. Schedule cleanup of old tables after verification period

### Monitoring the Transition

#### Verify New Quarantine Table is Receiving Data

```sql
-- Check if universal quarantine table has records
SELECT 
    source_table,
    COUNT(*) as record_count,
    MAX(last_modified_time) as latest_record
FROM ctl_dev_silver.system.quarantine_records
GROUP BY source_table
ORDER BY latest_record DESC;
```

#### Identify Data Still in Old Tables

```sql
-- Find records still in old per-table quarantine tables
SELECT 
    'callers_quarantine' as source_table,
    COUNT(*) as old_record_count
FROM ctl_dev_silver.chimeradb.callers_quarantine
UNION ALL
SELECT 
    'counselors_quarantine' as source_table,
    COUNT(*) as old_record_count
FROM ctl_dev_silver.chimeradb.counselors_quarantine;
```

#### Reconciliation Check

```sql
-- Verify migration completeness
WITH old_data AS (
    SELECT 'callers' as source_table, COUNT(*) as count FROM ctl_dev_silver.chimeradb.callers_quarantine
    UNION ALL
    SELECT 'counselors' as source_table, COUNT(*) as count FROM ctl_dev_silver.chimeradb.counselors_quarantine
),
new_data AS (
    SELECT source_table, COUNT(*) as count 
    FROM ctl_dev_silver.system.quarantine_records 
    GROUP BY source_table
)
SELECT 
    COALESCE(old_data.source_table, new_data.source_table) as source_table,
    COALESCE(old_data.count, 0) as old_count,
    COALESCE(new_data.count, 0) as new_count,
    CASE 
        WHEN old_data.count IS NULL THEN 'Migrated ✓'
        WHEN old_data.count = new_data.count THEN 'Complete ✓'
        ELSE 'Partial'
    END as status
FROM old_data FULL OUTER JOIN new_data USING (source_table);
```

---

## Troubleshooting Guide

### Issue 1: Quarantine Table Not Found

**Symptom:** Pipeline fails with error:
```
RuntimeError: Quarantine table check failed for ... SHOW TABLES error: ...
```

**Root Causes:**
1. Quarantine table doesn't exist yet (first pipeline run)
2. Wrong catalog specified (using Bronze instead of Silver)
3. Permission issues - user lacks access


### Issue 2: Data Not Being Quarantined

**Symptom:** Transformation failures don't appear in quarantine table

**Root Causes:**
1. Error handling in transformer not configured
2. Quarantine merge flow not registered

**Solution:**

```python
# Verify quarantine merge flow is registered in StreamingTableBuilder
if target_q_table and layer == "silver":
    StreamingTableBuilder.quarantine_merge_flow(
        target=target_q_table,
        source=full_view_name,
        config=self.config,
        condition="error_details IS NOT NULL",
        flow_name=f"{target_q_table}_quarantine_append",
    )
```

### Issue 3: Replayed Data Still Fails

**Symptom:** Records replay from quarantine but transformation fails again


**Solution:**

1. **Validate manual fixes** - Ensure corrected data matches expected format
2. **Update transformer logic** - May need rule relaxation
3. **Incremental fixes** - Fix fewer records at a time for debugging

### Issue 4: CDC Replay Not Merging

**Symptom:** Quarantine ready view has data but it's not being merged to main table

**Root Causes:**
1. CDC flow not registered
2. Primary key mismatch between views
3. `sequence_by` column missing or incorrect




---

## Summary

The Quarantine Table Workflow provides:

✅ **Automatic capture** of corrupted/invalid data  
✅ **Isolation** of bad data from production  
✅ **Manual intervention** capability for targeted fixes  
✅ **Automatic replay** with retry logic  
✅ **Data consistency** through CDC merge semantics  
✅ **Audit trail** with timestamps and error tracking  
✅ **Recovery path** without re-ingesting raw data  

This ensures your data pipeline is **resilient, traceable, and recoverable** in the face of data quality issues.
