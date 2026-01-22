# Chimera Data Quality Rules

**Ticket:** [DATA-1410](https://crisistextline.atlassian.net/browse/DATA-1410)  
**Date:** January 2026  
**Purpose:** Document data quality rules and expectations for Chimera data ingestion  
**Status:** Draft

## Overview

This document defines the data quality rules enforced during Chimera data transformation and ingestion. These rules ensure data integrity, consistency, and reliability for downstream analytics, AI applications, and research & insights teams.

This is an extensible document that will grow as we ingest more data sources.

---

## Data Quality Framework

### Validation Levels

1. **Critical (Blocking):** Violations prevent data from being ingested
2. **Warning (Non-blocking):** Violations are logged but data is ingested
3. **Informational:** Tracked for monitoring but no action required

### Enforcement Stages

- **Pre-ingestion:** Raw data validation before transformation
- **Transformation:** Rules applied during data processing
- **Post-ingestion:** Validation after data is loaded to target tables

---

## Universal Validation Rules (All Tables)

These rules apply to **every table** in the Chimera data pipeline.

### 1. Primary Key Validation

**Rule:** Primary key must be unique and not NULL

**Applies to:** All tables with `id` column

**Validation:**
- `id` column must exist
- `id` must be unique (no duplicates)
- `id` must not be NULL
- `id` must be valid UUID format (if UUID type)

**Great Expectations:**
```python
expect_column_to_exist(column="id")
expect_column_values_to_be_unique(column="id")
expect_column_values_to_not_be_null(column="id")
expect_column_values_to_match_regex(
    column="id",
    regex=r'^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'
)
```

**Severity:** Critical (Blocking)

---

### 2. Duplicate Row Detection

**Rule:** No full-row duplicates allowed

**Applies to:** All tables

**Validation:**
- Check if entire row (all columns) is duplicated
- Flag if >0% duplicate rate

**Great Expectations:**
```python
# Custom expectation for full row duplicates
expect_table_row_count_to_equal_distinct_row_count()
```

**Severity:** Warning (Log and investigate)

---

### 3. Required Field Completeness

**Rule:** Columns marked as required must not have NULL values

**Applies to:** All non-nullable columns

**Validation:**
- NULL percentage must be 0% for required fields
- Track NULL percentage for all columns

**Great Expectations:**
```python
expect_column_values_to_not_be_null(column="required_column")
```

**Severity:** Critical for required fields, Warning for optional fields with high NULL rate

---

### 4. Schema Consistency

**Rule:** Schema must match expected column definitions

**Applies to:** All tables

**Validation:**
- All expected columns must exist
- Column data types must match schema definition
- No unexpected columns (flag for review)

**Great Expectations:**
```python
expect_table_columns_to_match_ordered_list(
    column_list=["id", "column1", "column2", ...]
)
expect_column_values_to_be_of_type(
    column="id",
    type_="StringType"  # or appropriate type
)
```

**Severity:** Critical

---

### 5. Metadata Fields Validation

**Rule:** Standard metadata fields must be valid

**Applies to:** Tables with `created_at`, `updated_at`, `operation` fields

**Validation:**
- Timestamp fields must be valid ISO 8601 format
- `created_at` must be <= current time
- `updated_at` must be >= `created_at`
- `operation` must be in ['insert', 'update', 'delete', 'read']

**Great Expectations:**
```python
expect_column_values_to_be_dateutil_parseable(column="created_at")
expect_column_values_to_be_dateutil_parseable(column="updated_at")
expect_column_pair_values_A_to_be_greater_than_or_equal_to_B(
    column_A="updated_at",
    column_B="created_at"
)
expect_column_values_to_be_in_set(
    column="operation",
    value_set=["insert", "update", "delete", "read"]
)
```

**Severity:** Critical for timestamp consistency, Warning for future timestamps

---

## Data Type-Specific Validation Rules

### UUID Fields

**Applies to:** `id`, `*_id` columns with UUID format

**Validations:**
- Must match UUID format (8-4-4-4-12 hex pattern)
- Must not be NULL (if required)
- Must be unique (if primary key)

**Great Expectations:**
```python
expect_column_values_to_match_regex(
    column="uuid_column",
    regex=r'^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$',
    mostly=1.0
)
```

---

### String Fields

**Applies to:** Text/varchar columns

**Validations:**
- Length must be within acceptable range
- Must not contain only whitespace
- Check for unexpected special characters (if applicable)
- Trim leading/trailing whitespace

**Great Expectations:**
```python
expect_column_value_lengths_to_be_between(
    column="string_column",
    min_value=1,
    max_value=255
)
expect_column_values_to_not_match_regex(
    column="string_column",
    regex=r'^\s*$',  # only whitespace
    mostly=1.0
)
```

---

### Timestamp Fields

**Applies to:** `created_at`, `updated_at`, `scheduled_for`, `*_time` columns

**Validations:**
- Must be valid ISO 8601 format
- Must not be NULL (if required)
- Must not be in distant future (>1 year from now)
- Must not be too far in past (configurable threshold)
- Consistency: `updated_at` >= `created_at`

**Great Expectations:**
```python
expect_column_values_to_be_dateutil_parseable(column="timestamp_column")
expect_column_values_to_be_between(
    column="timestamp_column",
    min_value="2020-01-01T00:00:00Z",
    max_value="2027-12-31T23:59:59Z"
)
```

---

### Boolean Fields

**Applies to:** `available`, `consented`, `offered`, `is_*` columns

**Validations:**
- Must be true/false (not string representations)
- Must not be NULL (if required)
- Track distribution (% true vs false)

**Great Expectations:**
```python
expect_column_values_to_be_in_set(
    column="boolean_column",
    value_set=[True, False]
)
```

---

### Enum/Categorical Fields

**Applies to:** `status`, `language`, `availability`, `specialization` columns

**Validations:**
- Must be in predefined allowed values
- Alert on new unexpected values
- Track distribution of values

**Great Expectations:**
```python
expect_column_values_to_be_in_set(
    column="enum_column",
    value_set=["value1", "value2", "value3"]
)
expect_column_distinct_values_to_be_in_set(
    column="enum_column",
    value_set=["value1", "value2", "value3"]
)
```

---

### Foreign Key Fields

**Applies to:** Columns ending in `_id` that reference other tables

**Validations:**
- Must not be NULL (if required)
- Must exist in referenced table (referential integrity)
- Check for orphaned records

**Great Expectations:**
```python
# Requires lookup in parent table
expect_column_values_to_be_in_set(
    column="foreign_key_column",
    value_set=valid_parent_ids  # from parent table
)
```

---

## Table-Specific Validation Rules

### Table: `feedback_sampleaff1`

**Purpose:** Sample feedback data for affiliate testing

**Schema:**
| Column | Type | Required | Description |
|--------|------|----------|-------------|
| `id` | Integer | Yes | Primary key |
| `affiliate_id` | String | Yes | Affiliate identifier |
| `user_id` | String | Yes | User identifier |
| `operation` | String | Yes | CDC operation type |

**Specific Validations:**

1. **Primary Key:** Integer-based (not UUID)
   ```python
   expect_column_values_to_be_of_type(column="id", type_="IntegerType")
   expect_column_values_to_be_unique(column="id")
   ```

2. **Affiliate ID:** Sample data only (sampleaff1)
   ```python
   expect_column_values_to_be_in_set(
       column="affiliate_id",
       value_set=["sampleaff1"]
   )
   ```

3. **Test Data Flag:** This is sample data, not production
   - Monitor for growth (should remain low volume)
   - Alert if record count exceeds 100

**Severity Overrides:**
- Low priority - test data only

---

### Table: `follow_up_attempts_ctl`

**Purpose:** Follow-up attempt records - tracks individual attempts to reach texters

**Schema:**
| Column | Type | Required | Description |
|--------|------|----------|-------------|
| `id` | UUID | Yes | Primary key |
| `followup_id` | UUID | Yes | Foreign key to follow_ups_ctl |
| `conversation_id` | UUID | Yes | Conversation identifier |
| `affiliate_id` | String | Yes | Affiliate identifier |
| `status` | String | Yes | Attempt status |
| `operation` | String | Yes | CDC operation |
| `notes` | String | No | Optional notes |
| `created_at` | Timestamp | Yes | Creation timestamp |
| `updated_at` | Timestamp | Yes | Update timestamp |

**Specific Validations:**

1. **Status Values:**
   ```python
   expect_column_values_to_be_in_set(
       column="status",
       value_set=["initiated", "completed", "failed"]
   )
   ```

2. **Foreign Key - followup_id:**
   ```python
   # Must exist in follow_ups_ctl.id
   expect_column_values_to_be_in_set(
       column="followup_id",
       value_set=valid_followup_ids  # from follow_ups_ctl
   )
   ```

3. **Notes Field:** NULL acceptable (optional)
   ```python
   # No validation required - informational tracking only
   expect_column_values_null_rate_to_be_less_than(
       column="notes",
       threshold=1.0  # 100% NULL acceptable
   )
   ```

4. **Status Transition Metrics:**
   - Track % initiated → completed
   - Track % initiated → failed
   - Alert if failed rate > 20%

**Business Rules:**
- An attempt should have `created_at` <= `updated_at`
- Status should progress logically (no completed → initiated)

---

### Table: `follow_up_prompts_ctl`

**Purpose:** Follow-up prompt configurations - templates/settings for follow-up messages

**Schema:**
| Column | Type | Required | Description |
|--------|------|----------|-------------|
| `id` | UUID | Yes | Primary key |
| `conversation_id` | UUID | Yes | Source conversation |
| `texter_id` | UUID | Yes | Texter identifier |
| `affiliate_id` | String | Yes | Affiliate identifier |
| `name` | String | Yes | Anonymized name |
| `language` | String | Yes | Language code |
| `availability` | String | Yes | Time preference |
| `consented` | Boolean | Yes | Consent flag |
| `offered` | Boolean | Yes | Offer flag |
| `operation` | String | Yes | CDC operation |
| `created_at` | Timestamp | Yes | Creation timestamp |
| `updated_at` | Timestamp | Yes | Update timestamp |

**Specific Validations:**

1. **Language Values:**
   ```python
   expect_column_values_to_be_in_set(
       column="language",
       value_set=["en", "es"]  # Add languages as needed
   )
   expect_column_distinct_values_to_equal_set(
       column="language",
       value_set=["en", "es"]
   )
   ```
   - Alert if new language appears

2. **Availability Values:**
   ```python
   expect_column_values_to_be_in_set(
       column="availability",
       value_set=["morning", "afternoon", "evening"]
   )
   ```

3. **Consent Rate Monitoring:**
   ```python
   expect_column_values_to_be_in_set(
       column="consented",
       value_set=[True, False]
   )
   # Alert if True rate < 90%
   expect_column_mean_to_be_between(
       column="consented",
       min_value=0.9,
       max_value=1.0
   )
   ```

4. **Offered Flag:**
   ```python
   expect_column_values_to_be_in_set(
       column="offered",
       value_set=[True, False]
   )
   # All records should have offered=True (100%)
   expect_column_proportion_of_unique_values_to_be_between(
       column="offered",
       min_value=1.0,
       max_value=1.0
   )
   ```

**Business Rules:**
- If `consented` = True, then `offered` must = True
- `name` should follow pattern "Anon XXXXXX"
- Track consent rates by affiliate_id

---

### Table: `follow_ups_ctl`

**Purpose:** Primary follow-up records - main table for follow-up conversations

**Schema:**
| Column | Type | Required | Description |
|--------|------|----------|-------------|
| `id` | UUID | Yes | Primary key |
| `followup_prompt_id` | UUID | Yes | Foreign key to prompts |
| `source_conversation_id` | UUID | Yes | Original conversation |
| `texter_id` | UUID | Yes | Texter identifier |
| `affiliate_id` | String | Yes | Affiliate identifier |
| `context` | String | Yes | Creation context |
| `status` | String | Yes | Follow-up status |
| `operation` | String | Yes | CDC operation |
| `scheduled_for` | Timestamp | Yes | Scheduled time |
| `created_at` | Timestamp | Yes | Creation timestamp |
| `updated_at` | Timestamp | Yes | Update timestamp |

**Specific Validations:**

1. **Status Values:**
   ```python
   expect_column_values_to_be_in_set(
       column="status",
       value_set=["pending", "initiated", "completed", "cancelled"]
   )
   ```

2. **Foreign Key - followup_prompt_id:**
   ```python
   # Must exist in follow_up_prompts_ctl.id
   expect_column_values_to_be_in_set(
       column="followup_prompt_id",
       value_set=valid_prompt_ids  # from follow_up_prompts_ctl
   )
   ```

3. **Scheduled Time Validation:**
   ```python
   expect_column_values_to_be_dateutil_parseable(column="scheduled_for")
   # scheduled_for should be >= created_at
   expect_column_pair_values_A_to_be_greater_than_or_equal_to_B(
       column_A="scheduled_for",
       column_B="created_at"
   )
   ```

4. **Stale Record Detection:**
   ```python
   # Alert if scheduled_for is in past and status="pending"
   # Custom validation needed
   ```

5. **Context Value Tracking:**
   ```python
   # Currently all records have "Follow-up created from prompt"
   expect_column_values_to_be_in_set(
       column="context",
       value_set=["Follow-up created from prompt"]
   )
   ```

**Business Rules:**
- `scheduled_for` should typically be 1-7 days after `created_at`
- Alert if `scheduled_for` > 7 days from `created_at`
- Alert if status="pending" and `scheduled_for` < current_time (stale)
- Status progression: pending → initiated → completed (or cancelled)

**Metrics to Track:**
- Pending → Initiated conversion rate
- Initiated → Completed conversion rate
- Average time from pending to initiated
- Average time from created to scheduled

---

## Cross-Table Referential Integrity Rules

### Follow-up Workflow Chain

**Relationship Diagram:**
```
follow_up_prompts_ctl (configuration)
         ↓ (followup_prompt_id)
   follow_ups_ctl (main records)
         ↓ (followup_id)
follow_up_attempts_ctl (attempt tracking)
```

**Validation Rules:**

1. **Prompt → Follow-up Reference:**
   ```python
   # All followup_prompt_id in follow_ups_ctl must exist in follow_up_prompts_ctl.id
   valid_prompt_ids = spark.table("follow_up_prompts_ctl").select("id").distinct()
   follow_ups = spark.table("follow_ups_ctl")
   
   expect_column_values_to_be_in_set(
       column="followup_prompt_id",
       value_set=valid_prompt_ids
   )
   ```

2. **Follow-up → Attempt Reference:**
   ```python
   # All followup_id in follow_up_attempts_ctl must exist in follow_ups_ctl.id
   valid_followup_ids = spark.table("follow_ups_ctl").select("id").distinct()
   attempts = spark.table("follow_up_attempts_ctl")
   
   expect_column_values_to_be_in_set(
       column="followup_id",
       value_set=valid_followup_ids
   )
   ```

3. **Orphaned Record Detection:**
   - Check for follow_ups without corresponding prompts
   - Check for attempts without corresponding follow_ups
   - Alert if orphaned count > 0

**Severity:** Critical (Blocking) - referential integrity must be maintained

---

## Excluded Tables (Synthetic Data)

The following tables contain synthetic/test data and are **excluded** from production data quality rules:

- `callers` - Synthetic user data
- `counselors` - Synthetic counselor data  
- `queue_entries` - Synthetic queue data

**Rationale:** Used for load testing and development only, not production data.

---

### Table: `feedback_sampleaff1`

**Purpose:** Sample feedback data for affiliate testing

**Critical Rules:**
- `id` must be unique (Primary Key)
- `id` must not be NULL
- `affiliate_id` must not be NULL

**Warning Rules:**
- None currently defined

**Informational Metrics:**
- Track record count per affiliate
- Monitor for new affiliate additions

---

### Table: `follow_up_attempts_ctl`

**Purpose:** Follow-up attempt records - tracks individual attempts to reach texters

**Critical Rules:**
- `id` must be unique (Primary Key)
- `id` must not be NULL
- `followup_id` must not be NULL (Foreign Key)
- `conversation_id` must not be NULL
- `affiliate_id` must not be NULL
- `status` must be in allowed values: ['initiated', 'completed', 'failed']

**Warning Rules:**
- `notes` field may be NULL (optional field)

**Foreign Key Constraints:**
- `followup_id` → `follow_ups_ctl.id`

**Informational Metrics:**
- Track status distribution (initiated vs completed vs failed)
- Monitor attempt success rates
- Track average time to completion

---

### Table: `follow_up_prompts_ctl`

**Purpose:** Follow-up prompt configurations - templates/settings for follow-up messages

**Critical Rules:**
- `id` must be unique (Primary Key)
- `id` must not be NULL
- `conversation_id` must not be NULL
- `texter_id` must not be NULL
- `affiliate_id` must not be NULL
- `language` must not be NULL
- `availability` must be in allowed values: ['morning', 'afternoon', 'evening']
- `consented` must be boolean (true/false)
- `offered` must be boolean (true/false)

**Warning Rules:**
- Alert if `consented` rate drops below 90%
- Alert if new `language` values appear (currently only 'en')

**Informational Metrics:**
- Track consent rates over time
- Monitor availability slot distribution
- Track language distribution

---

### Table: `follow_ups_ctl`

**Purpose:** Primary follow-up records - main table for follow-up conversations

**Critical Rules:**
- `id` must be unique (Primary Key)
- `id` must not be NULL
- `followup_prompt_id` must not be NULL (Foreign Key)
- `source_conversation_id` must not be NULL
- `texter_id` must not be NULL
- `affiliate_id` must not be NULL
- `status` must be in allowed values: ['pending', 'initiated', 'completed', 'cancelled']
- `scheduled_for` must not be NULL
- `scheduled_for` must be a valid timestamp

**Warning Rules:**
- Alert if `scheduled_for` is in the past and `status` is still 'pending' (stale records)
- Alert if time between `created_at` and `scheduled_for` is > 7 days

**Foreign Key Constraints:**
- `followup_prompt_id` → `follow_up_prompts_ctl.id`

**Informational Metrics:**
- Track status transition rates (pending → initiated → completed)
- Monitor average time from pending to initiated
- Track completion rates

---

## Cross-Table Rules

### Referential Integrity

**Follow-up Workflow Chain:**
```
follow_up_prompts_ctl (config)
         ↓
   follow_ups_ctl (main records)
         ↓
follow_up_attempts_ctl (attempt tracking)
```

**Validation Rules:**
1. All `followup_prompt_id` in `follow_ups_ctl` must exist in `follow_up_prompts_ctl.id`
2. All `followup_id` in `follow_up_attempts_ctl` must exist in `follow_ups_ctl.id`
3. Orphaned records should be flagged and investigated

---

## General Data Quality Rules

### Primary Key Rules (All Tables)

**Critical Rules:**
- Primary key (`id` field) must be unique across all records
- Primary key must not be NULL
- Primary key must be a valid UUID format (if applicable)

**Validation Method:**
```sql
-- Check for duplicates
SELECT id, COUNT(*) as count
FROM table_name
GROUP BY id
HAVING COUNT(*) > 1
```

**Action on Violation:**
- Block ingestion
- Log error with duplicate IDs
- Alert data engineering team

---

### NULL Handling Policy

**Default Policy:**
- Required fields (marked as NOT NULL in schema) must never be NULL
- Optional fields may contain NULL values but should be explicitly documented
- Percentage of NULL values should be monitored for all columns

**Monitoring Thresholds:**
- **Critical:** Required field has >0% NULL rate
- **Warning:** Optional field has >50% NULL rate (may indicate data quality issue)
- **Informational:** Track NULL rate trends over time

**Known Acceptable NULL Fields:**
- `follow_up_attempts_ctl.notes` - Optional field, 100% NULL is acceptable

---

### Timestamp Validation

**Rules for timestamp fields:**
- Must be valid ISO 8601 format
- Must not be NULL (for required timestamp fields)
- `created_at` must be <= current time
- `updated_at` must be >= `created_at`
- `scheduled_for` (in follow_ups) must be >= `created_at`

**Example Validation:**
```python
# Timestamp consistency check
df.filter(
    (col('updated_at') < col('created_at'))
).count() == 0
```

---

### Data Type Validation

**Enforcement:**
- Boolean fields must be true/false (not string representations)
- UUID fields must match UUID format pattern
- Timestamp fields must parse as valid timestamps
- Enum fields must match allowed values list

---

## Monitoring & Alerting

### Daily Quality Checks

**Automated Validations:**
1. Primary key uniqueness check (all tables)
2. NULL percentage check (required fields)
3. Foreign key integrity check
4. Status value validation (enum checks)
5. Timestamp consistency validation

### Alert Conditions

**Critical Alerts (Page on-call):**
- Primary key duplicates detected
- Required field NULL violations
- Foreign key integrity failures
- Data ingestion pipeline failures

**Warning Alerts (Slack notification):**
- Optional field NULL rate > 75%
- Stale records detected (scheduled_for in past)
- Unexpected enum values
- Consent rate < 90%

**Informational Logs:**
- Daily record counts
- Status distribution changes
- NULL rate trends

---

## Implementation Strategy

### Phase 1: Core Validations (Current)
- ✅ Primary key uniqueness
- ✅ Required field NULL checks
- ✅ Data type validation
- ✅ Basic foreign key checks

### Phase 2: Advanced Validations (Next Sprint)
- ⏳ Cross-table referential integrity
- ⏳ Business rule validations
- ⏳ Temporal consistency checks
- ⏳ Automated anomaly detection

### Phase 3: Monitoring & Observability (Future)
- ⏳ Real-time quality dashboards
- ⏳ Trend analysis and anomaly detection
- ⏳ Automated remediation workflows
- ⏳ Data lineage tracking

---

## Great Expectations Configuration

### Expectations Catalog

**Primary Key Uniqueness:**
```python
expect_column_values_to_be_unique(column="id")
expect_column_values_to_not_be_null(column="id")
```

**Foreign Key Integrity:**
```python
# follow_ups_ctl.followup_prompt_id → follow_up_prompts_ctl.id
expect_column_values_to_be_in_set(
    column="followup_prompt_id",
    value_set=valid_prompt_ids
)
```

**Enum Value Validation:**
```python
# follow_up_attempts_ctl.status
expect_column_values_to_be_in_set(
    column="status",
    value_set=["initiated", "completed", "failed"]
)
```

**Timestamp Consistency:**
```python
# updated_at >= created_at
expect_column_pair_values_A_to_be_greater_than_or_equal_to_B(
    column_A="updated_at",
    column_B="created_at"
)
```

---

## Exclusions & Exceptions

### Synthetic Data Tables

The following tables contain synthetic/test data and are **excluded** from production data quality rules:

- `callers` - Synthetic user data for testing
- `counselors` - Synthetic counselor data for testing
- `queue_entries` - Synthetic queue data for testing


**Rationale:** Used for load testing and development only, not production data.

---

## Monitoring & Alerting Strategy

### Daily Automated Checks

**Schedule:** Run daily at 6:00 AM UTC after ingestion completes

**Validation Pipeline:**
1. Universal validations (all tables)
2. Data type-specific validations
3. Table-specific validations
4. Cross-table referential integrity
5. Generate quality report

### Alert Severity Levels

**Critical Alerts (Page On-Call):**
- Primary key duplicates detected
- Required field NULL violations (>0%)
- Foreign key integrity failures
- Schema changes (unexpected columns)
- Data ingestion pipeline failures

**Warning Alerts (Slack #data-quality):**
- Optional field NULL rate > 75%
- Stale records detected (scheduled_for in past, status=pending)
- Unexpected enum values
- Consent rate < 90%
- Status transition anomalies

**Informational Logs (Dashboard only):**
- Daily record counts by table
- Status distribution percentages
- NULL rate trends
- Data volume metrics

### Quality Metrics Dashboard

**Key Metrics to Track:**
- Table row counts (daily trend)
- NULL percentage by column (time series)
- Duplicate record rates
- Foreign key validation pass rate
- Status distribution (by table)
- Data freshness (last ingestion timestamp)
- Alert frequency by type

---

## Implementation Plan

### Phase 1: Foundation (Sprint 1) ✅
- [x] Document universal validation rules
- [x] Document data type-specific rules
- [x] Document table-specific rules
- [x] Define Great Expectations examples
- [x] Define monitoring strategy

### Phase 2: Core Implementation (Sprint 2)
- [ ] Implement universal validations in pipeline
- [ ] Implement data type validations
- [ ] Set up Great Expectations suite
- [ ] Create validation pipeline
- [ ] Configure basic alerting

### Phase 3: Table-Specific Rules (Sprint 3)
- [ ] Implement follow_up_attempts_ctl validations
- [ ] Implement follow_up_prompts_ctl validations
- [ ] Implement follow_ups_ctl validations
- [ ] Implement feedback_sampleaff1 validations
- [ ] Test end-to-end validation flow

### Phase 4: Advanced Features (Sprint 4)
- [ ] Implement cross-table referential integrity checks
- [ ] Build quality metrics dashboard
- [ ] Set up automated alerting
- [ ] Create data quality SLAs
- [ ] Document incident response procedures

### Phase 5: Continuous Improvement (Ongoing)
- [ ] Add ML-based anomaly detection
- [ ] Implement drift detection
- [ ] Automate baseline generation
- [ ] Expand to additional tables
- [ ] Quarterly rule review and updates

---

## Validation Rule Summary by Table

### Quick Reference Matrix

| Table | Primary Key | Foreign Keys | Enum Fields | Required Fields | Optional Fields |
|-------|-------------|--------------|-------------|-----------------|-----------------|
| `feedback_sampleaff1` | `id` (int) | None | `operation` | id, affiliate_id, user_id, operation | None |
| `follow_up_attempts_ctl` | `id` (UUID) | `followup_id` | `status`, `operation` | All except `notes` | `notes` |
| `follow_up_prompts_ctl` | `id` (UUID) | None | `language`, `availability`, `operation` | All fields | None |
| `follow_ups_ctl` | `id` (UUID) | `followup_prompt_id` | `status`, `operation` | All fields | None |

### Validation Count by Severity

| Severity | Universal | Data Type | Table-Specific | Cross-Table | Total |
|----------|-----------|-----------|----------------|-------------|-------|
| Critical | 5 | 12 | 15 | 3 | 35 |
| Warning | 1 | 3 | 8 | 0 | 12 |
| Informational | 0 | 2 | 10 | 0 | 12 |

---

## Change Log

| Date | Version | Changes | Author |
|------|---------|---------|--------|
| 2026-01-22 | 1.0 | Initial draft - Complete validation framework | Data Engineering |
| 2026-01-22 | 1.1 | Reorganized: Universal, Data Type, Table-specific sections | Data Engineering |

---

## References

- [Chimera Tables Exploratory Analysis](./chimera-tables-exploratory-analysis.md)
- [Wakanda Data Pipeline - CTL Prod Metadata](https://github.com/CrisisTextLine/wakanda-data-pipeline/blob/main/etl-jobs/docs/data-assets-metadata-ctl-prod.md)
- [Great Expectations Documentation](https://docs.greatexpectations.io/)
- [DATA-1410 Jira Ticket](https://crisistextline.atlassian.net/browse/DATA-1410)

---

## Appendix: Great Expectations Suite Example

### Complete Validation Suite Template

```python
import great_expectations as gx
from great_expectations.core.expectation_suite import ExpectationSuite

def create_chimera_validation_suite(table_name):
    """
    Create Great Expectations suite for Chimera table
    """
    suite = ExpectationSuite(expectation_suite_name=f"{table_name}_validation")
    
    # Universal validations
    suite.add_expectation(
        gx.expectations.ExpectColumnToExist(column="id")
    )
    suite.add_expectation(
        gx.expectations.ExpectColumnValuesToBeUnique(column="id")
    )
    suite.add_expectation(
        gx.expectations.ExpectColumnValuesToNotBeNull(column="id")
    )
    
    # Timestamp validations (if applicable)
    if "created_at" in columns:
        suite.add_expectation(
            gx.expectations.ExpectColumnValuesToBeDateutilParseable(
                column="created_at"
            )
        )
        suite.add_expectation(
            gx.expectations.ExpectColumnPairValuesAToBeGreaterThanOrEqualToB(
                column_A="updated_at",
                column_B="created_at"
            )
        )
    
    return suite
```

---

## Contact & Support

**Data Quality Team:**
- Slack: #data-quality
- Email: data-eng@crisistextline.org
- On-Call: PagerDuty rotation

**Escalation Path:**
1. Data Quality Alerts → #data-quality channel
2. Critical Issues → Page on-call engineer
3. Business Impact → Escalate to Data Engineering Manager
4. Production Down → Incident Commander + CTO
