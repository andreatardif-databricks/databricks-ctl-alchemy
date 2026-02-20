# Quarantine Table Workflow Documentation

## Overview

The Quarantine Table system is a sophisticated data recovery mechanism implemented in the CTL Alchemy pipeline framework. It automatically captures corrupted, invalid, or transformation-failed records in a dedicated quarantine table, allowing data engineers to manually fix the data and replay it through transformations until it successfully processes.

This document provides a comprehensive guide to understanding, troubleshooting, and managing the quarantine table workflow.

## Table of Contents

1. [Architecture Overview](#architecture-overview)
2. [How Corrupted Data is Captured](#how-corrupted-data-is-captured)
3. [Quarantine Table Structure](#quarantine-table-structure)
4. [Manual Data Fix Process](#manual-data-fix-process)
5. [Data Replay and Recovery](#data-replay-and-recovery)
6. [Implementation Details](#implementation-details)
7. [Troubleshooting Guide](#troubleshooting-guide)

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
- Update `error_details` to null when ready for replay and set `recovery_status` = "ready"

**Phase 3: Replay & Merge (Bronze Pipeline)**
- if quarantine table exists -> Quarantine ready records → Bronze CDC Merge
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
- **Schema Mismatches**: When incoming data doesn't match expected structure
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

### Schema Definition

The generic quarantine table uses a schema-agnostic approach with JSON serialization:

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
Affected Field: email (in record_data JSON)
Action: Update the record_data JSON with corrected email
```

#### Example 2: Department ID Not Found
```
Error: Foreign key violation: department_id=999 not found in dim_department
Affected Field: department_id (in record_data JSON)
Action: Verify correct department_id or create missing dimension record
```

#### Example 3: Type Conversion Failure
```
Error: Cannot convert "ABC123" to INT
Affected Field: salary (in record_data JSON)
Action: Correct to valid numeric value "75000" in JSON
```

### Step 3: Fix the Data (JSON-based)

**Update quarantined record:**
```sql
-- Mark record as being fixed
UPDATE ctl_dev_silver.system.quarantine_records
SET recovery_status = 'fixing'
WHERE reprocessing_id = '550e8400-e29b-41d4-a716-446655440000';

-- Update the JSON record_data with corrected values
UPDATE ctl_dev_silver.system.quarantine_records
SET record_data = json_set(record_data, '$.email', '"john.doe@company.com"'),
    recovery_status = 'ready',
    last_modified_time = current_timestamp()
WHERE reprocessing_id = '550e8400-e29b-41d4-a716-446655440000';
```

### Step 3: Apply Fixes

**Recommended Approach: Direct SQL Update**

```sql
-- Fix individual records with specific corrections
UPDATE ctl_external_contractors_v4c_silver.chimeradb.employee_quarantine
SET 
    email = 'john.doe@company.com',
    last_fix_timestamp = current_timestamp(),
    quarantine_status = 'FIXING'
WHERE id = 'EMP123' AND quarantine_status = 'READY';
```

**Batch Fix Example:**

```sql
-- Fix multiple records with the same issue
UPDATE ctl_external_contractors_v4c_silver.chimeradb.employee_quarantine
SET 
    department_id = 10,
    last_fix_timestamp = current_timestamp(),
    quarantine_status = 'FIXING',
    error_details = CONCAT(error_details, ' | FIXED: department_id corrected to 10')
WHERE 
    error_details LIKE '%Foreign key violation%'
    AND quarantine_status = 'READY'
    AND error_timestamp > date_sub(current_date(), 7);  -- Last 7 days
```

### Step 4: Update Quarantine Status

After manual fixes are applied:

```sql
UPDATE ctl_external_contractors_v4c_silver.chimeradb.employee_quarantine
SET quarantine_status = 'READY_FOR_REPLAY'
WHERE id IN ('EMP123', 'EMP456')
  AND quarantine_status = 'FIXING';
```

---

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
                                        (BRONZE PIPELINE reads from Silver)
                                        ├─ Filters: error_details IS NULL
                                        ├─ Drops: quarantine tracking columns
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
           error_count++, status→FAILED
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
