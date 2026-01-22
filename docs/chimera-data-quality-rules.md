# Chimera Data Quality Rules

**Ticket:** [DATA-1410](https://crisistextline.atlassian.net/browse/DATA-1410)  
**Date:** January 2026  
**Purpose:** Document data quality rules and expectations for Chimera data ingestion  
**Status:** Draft

## Overview

This document defines the data quality rules enforced during Chimera data transformation and ingestion. These rules ensure data integrity, consistency, and reliability for downstream analytics, AI applications, and research & insights teams.

**Scope:**
- Primary keys uniqueness validation
- NULL handling policies
- Foreign key integrity
- Data type validation
- Business rule constraints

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

## Table-Specific Rules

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

**Rationale:** These tables are used for load testing and development purposes only and do not represent production data.

---

## Change Log

| Date | Version | Changes | Author |
|------|---------|---------|--------|
| 2026-01-22 | 1.0 | Initial draft - Core validation rules defined | Data Engineering |

---

## References

- [Chimera Tables Exploratory Analysis](./chimera-tables-exploratory-analysis.md)
- [Wakanda Data Pipeline - CTL Prod Metadata](https://github.com/CrisisTextLine/wakanda-data-pipeline/blob/main/etl-jobs/docs/data-assets-metadata-ctl-prod.md)
- [Great Expectations Documentation](https://docs.greatexpectations.io/)

---

## Future Enhancements

1. **Machine Learning-based Quality Checks**
   - Anomaly detection for unusual patterns
   - Drift detection for distribution changes

2. **Advanced Referential Integrity**
   - Cascade validation across multiple table relationships
   - Temporal consistency validation

3. **Data Profiling Automation**
   - Automated baseline generation
   - Continuous profiling with alerts on significant changes

4. **SLA Monitoring**
   - Track data freshness
   - Monitor ingestion latency
   - Alert on delayed or missing data
