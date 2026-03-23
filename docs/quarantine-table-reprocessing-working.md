# Quarantine Table Workflow Documentation

## Overview

The Quarantine Table system is a sophisticated data recovery mechanism implemented in the CTL Alchemy pipeline framework. It automatically captures corrupted, invalid, or transformation-failed records in a dedicated quarantine table, allowing data engineers to manually fix the data and replay it through transformations until it successfully processes.

This document provides a comprehensive guide to understanding, troubleshooting, and managing the quarantine table workflow.

## Table of Contents
1. [Latest Approach](#Latest-Approach:-Decoupled-Reprocessing-with-CDF)
1. [NEW ARCHITECTURE: Universal Quarantine Table](#executive-summary)
2. [Architecture Overview](#old-architecture-overview)
2. [How Corrupted Data is Captured](#how-corrupted-data-is-captured)
3. [Quarantine Table Structure](#quarantine-table-structure)
4. [Data Replay and Recovery](#data-replay-and-recovery)
5. [Implementation Details](#implementation-details)
6. [Troubleshooting Guide](#troubleshooting-guide)

---

## Latest Approach: Decoupled Reprocessing with CDF

The most recent evolution of the quarantine workflow introduces a **decoupled reprocessing architecture** that leverages Databricks Change Data Feed (CDF) for reliable, declarative data recovery. This approach separates human intervention from pipeline execution, ensuring the pipeline remains purely reactive and eliminating the need for complex status tracking.

### Reprocessing Flow

```
Data engineer fixes record
        │
        │ 1. INSERT corrected row
        ▼
reprocessing_records   ← CDF-enabled Delta table (Bronze catalog)
        │
        │ dp.create_auto_cdc_flow()
        │ (reads CDF log, checkpoints offset)
        ▼
Bronze Table                ← merges on primary_keys, sequence_by wins
        │
        │ CDF (read_change_feed: true)
        ▼
Silver Pipeline             ← re-applies transformations automatically
        │
        ├─ passes ──► Silver Table
        └─ fails  ──► Quarantine Table (new entry, awaiting next fix)

Data engineer then issues:
        2. UPDATE {table}_quarantine
           SET recovery_status = 'resolved'
           WHERE id = {id}
```

### Key Innovations

**CDF-Driven Reprocessing**: Instead of status column tracking, the pipeline uses Databricks Change Data Feed to automatically detect and process corrected records. The `reprocessing_records` table is CDF-enabled, allowing the Bronze pipeline to react to inserts without manual triggering.

**Decoupled Intervention**: The two-step process (staging insert + quarantine update) keeps human intervention outside the pipeline:
- **Step 1**: Data engineer inserts corrected data → Pipeline automatically processes it
- **Step 2**: Data engineer acknowledges success → Explicit verification step

**Sequence-Based Deduplication**: The existing `sequence_by` configuration in YAML handles duplicate inserts naturally, eliminating the need for custom reprocessing status tracking.

**Purely Declarative Pipeline**: By removing status write-backs from Silver to Quarantine, the pipeline stays focused on transformations while CDF handles the change detection reliably.

### Benefits

- **Reliability**: CDF provides guaranteed delivery and checkpointing, more robust than status columns
- **Simplicity**: No complex upsert logic for status tracking
- **Observability**: Clear separation between automated processing and human verification
- **Scalability**: Leverages Delta Lake's native change tracking capabilities

### Future Considerations

The universal quarantine table remains a strong long-term goal for cross-pipeline observability. This decoupled approach keeps the MVP scope tight while establishing a foundation for future enhancements as the governance model matures.

---

## Fixed-Schema Staging Table with JSON Payload

The approach is to maintain a fixed-schema staging table that is not managed by the DLT pipeline. In this design, the table would contain a predefined set of columns, one of which (say `reprocessing_data`) would store a JSON payload containing all the fields required for downstream processing.

### How This Would Work

- The staging table schema remains stable over time.
- All dynamic or evolving fields are encapsulated inside the JSON column.
- The table itself can be created and managed via the CI pipeline, giving us more control over ownership and permissions.
- The DLT or downstream processing logic would parse the JSON column at runtime.

### Advantages of This Approach

- Greater flexibility around permissions, since the table is not owned by DLT.
- Easier to support reprocessing and manual interventions.
- Table lifecycle (creation, grants, changes) can be managed independently via CI/CD.

### Challenges and Trade-offs

- Schema drift must be handled explicitly in the code, since changes to the underlying schema will now be reflected in the JSON payload rather than the table schema.
- Additional logic is required to validate, parse, and evolve the JSON structure safely.

---

# Quarantine Recovery POC - Branch Documentation

The Proof of Concept for the new centralized architecture is complete and fully validated. This implementation introduces a single-table quarantine model with dynamic JSON flattening and a "Gatekeeper" check to optimize performance when no records are pending.

### Reference Branches

* **New Architecture (Current Implementation):** [DATA-1724/POC_for_single_quarantine_tbl](https://github.com/CrisisTextLine/alchemy/tree/DATA-1724/POC_for_single_quarantine_tbl)
    * *Features:* Centralized `quarantine_records` table, JSON `record_data` parsing, and empty-check logic.
    
* **Old Architecture (Previous Approach):** [POC_quaratine_reprocess_test](https://github.com/CrisisTextLine/alchemy/tree/POC_quaratine_reprocess_test)
    * *Context:* Original table-specific recovery sinks used for baseline comparison.


---

## NEW ARCHITECTURE: Universal Quarantine Table (Current Approach)

### Executive Summary
The pipeline framework has transitioned from a **single universal quarantine table** to a **per-table quarantine architecture** to a approach again with a single reprocessing staging table in bronze layer.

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
  pipeline_name STRING,              
  job_run_id STRING,               
  pipeline_id STRING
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


## Data reprocessing 

While the core merge logic remains unchanged from the original architecture, the data ingestion layer has been consolidated. Records are now retrieved from a centralized quarantine table, where the record_data JSON payload is parsed into its constituent columns. Implementation details can be cross-referenced in the Old Approach section.

## Old Architecture Overview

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
- Failures → Capture to Quarantine Table append to `error_details`and `recovery_status` = "failed" (if multiple fails occur in one run , all the errors are appended in error_details as it an array)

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
this error data is appended in the error_details column( won't loose any error for that run and doesn't crash the pipeline).
Once all the transformations have been completed, this transformed data is merged with silver table which has a check error_details is NULL hence filtering the error causing data.

One more merge with quarantine table is done with a condition error_details is not null. Further conditions are covered in the recovery and replay part of documentation.

### 3. Quarantine Table Creation

The quarantine table is automatically created in the **Silver catalog** with the following pattern:

```
ctl_dev_silver.<schema>.<table_name>_quarantine
```

**Example:**
```
ctl_dev_silver.chimeradb.callers_quarantine
```

> ⚠️ **Important**: The quarantine table ALWAYS lives in the **Silver catalog**, regardless of which catalog the input data comes from (Bronze or Silver).

---

## Quarantine Table Structure

### Schema Definition

The quarantine table extends the original table schema with tracking columns for failure and recovery management:

```
Original Columns:
├── id (PK)
├── name
├── email
├── salary
└── department_id

Quarantine-Specific Columns:
├── error_details (STRING)              # Exact error message (NULL = ready for replay)
├── recovery_status (STRING)            # READY, FIXING, REPROCESSING, SUCCESS, FAILED
├── reprocessing_id (STRING, NULLABLE)  # Surrogate key for tracking replay attempts
└── last_modified_time (TIMESTAMP)      # For CDC merge sequencing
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
    *,
    error_details,
    error_timestamp,
    quarantine_status,
    error_count
FROM ctl_external_contractors_v4c_silver.chimeradb.employee_quarantine
WHERE quarantine_status = 'READY'
ORDER BY error_timestamp DESC
LIMIT 100;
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

### Code Flow: `MergeLoader.build_and_register()` - Bronze & Silver Pipeline Split

The `MergeLoader` handles both replay flow (Bronze pipeline) and main processing flow (Silver pipeline):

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

### Catalog Architecture

```
Bronze Catalog (ctl_external_contractors_v4c)
└── chimeradb
    ├── employee (raw data)
    ├── department (raw data)
    └── [other bronze tables]

Silver Catalog (ctl_external_contractors_v4c_silver)
└── chimeradb
    ├── employee (cleaned/validated)
    ├── employee_quarantine (error records with tracking)
    ├── employee_quarantine_ready_view (for replay)
    ├── department (cleaned/validated)
    ├── department_quarantine (error records)
    └── [other silver tables + quarantines]

```

### Quarantine Table Check Logic

```python
def _table_exists_sql(spark: SparkSession, fqtn: str) -> bool:
    """
    Check if quarantine table exists in silver catalog.
    CRITICAL: Always uses silver catalog, not input catalog.
    """
    fqtn = fqtn.strip()
    
    # Always check in silver catalog
    silver_catalog = "ctl_external_contractors_v4c_silver"
    schema = "chimeradb"
    table = extract_table_name(fqtn)
    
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
