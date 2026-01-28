# Chimera Data Quality Rules

**Ticket:** [DATA-1410](https://crisistextline.atlassian.net/browse/DATA-1410)  
**Purpose:** Document data quality rules and expectations for Chimera data ingestion  

## Overview

This document defines the data quality rules for Chimera data transformation and ingestion. These rules ensure data integrity, consistency, and reliability for downstream analytics, AI applications, and research & insights teams.

---

## Table-Specific Validation Rules

### Table: `feedback_sampleaff1`

Sample feedback data for affiliate testing

**Schema:**

| Column | Type | Required | Description |
|--------|------|----------|-------------|
| `id` | Integer | Yes | Primary key |
| `affiliate_id` | String | Yes | Affiliate identifier |
| `user_id` | String | Yes | User identifier |
| `operation` | String | Yes | CDC operation type |

**Validations:**

- `id`: must be integer type, unique, not null (Critical)
- `affiliate_id`: must not be NULL (Critical)
- `user_id`: must not be NULL (Critical)
- `operation`: must not be NULL (Critical)

---

### Table: `follow_up_attempts_ctl`

Follow-up attempt records - tracks individual attempts to reach texters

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

**Validations:**

- `id`: must be unique, not NULL (Critical)
- `followup_id`: must not be NULL, must exist in follow_ups_ctl.id (Critical)
- `conversation_id`: must not be NULL (Critical)
- `affiliate_id`: must not be NULL (Critical)
- `status`: must be in ["initiated", "completed", "failed"] (Critical)
- `operation`: must not be NULL (Critical)
- `created_at`: must be valid timestamp, must be <= updated_at (Critical)
- `updated_at`: must be valid timestamp (Critical)

---

### Table: `follow_up_prompts_ctl`

Follow-up prompt configurations - templates/settings for follow-up messages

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

**Validations:**

- `id`: must be unique, not NULL (Critical)
- `conversation_id`: must not be NULL (Critical)
- `texter_id`: must not be NULL (Critical)
- `affiliate_id`: must not be NULL (Critical)
- `name`: must not be NULL (Critical)
- `language`: must not be NULL (Critical)
- `availability`: must be in ["morning", "afternoon", "evening"] (Critical)
- `consented`: must be boolean (true/false) (Critical)
- `offered`: must be boolean (true/false) (Critical)
- `operation`: must not be NULL (Critical)
- `created_at`: must be valid timestamp (Critical)
- `updated_at`: must be valid timestamp (Critical)
- `consented`: must not be NULL (Critical)
- `language`: alert if new values appear, currently only 'en' (Warning)

---

### Table: `follow_ups_ctl`

Primary follow-up records - main table for follow-up conversations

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

**Validations:**

- `id`: must be unique, not NULL (Critical)
- `followup_prompt_id`: must not be NULL, must exist in follow_up_prompts_ctl.id (Critical)
- `source_conversation_id`: must not be NULL (Critical)
- `texter_id`: must not be NULL (Critical)
- `affiliate_id`: must not be NULL (Critical)
- `context`: must not be NULL (Critical)
- `status`: must be in ["pending", "initiated", "completed", "cancelled"] (Critical)
- `operation`: must not be NULL (Critical)
- `scheduled_for`: must not be NULL, must be valid timestamp (Critical)
- `created_at`: must be valid timestamp (Critical)
- `updated_at`: must be valid timestamp (Critical)
- `scheduled_for`: alert if in past and status="pending" (Warning)
- `scheduled_for`: alert if > 7 days from created_at (Warning)

---

## Excluded Tables (Synthetic Data)
tables contain synthetic/test data and are **excluded** from production data quality rules:

- `callers` - Synthetic user data
- `counselors` - Synthetic counselor data  
- `queue_entries` - Synthetic queue data

These are used for load testing and development only, not production data.

---

## Cross-Table Referential Integrity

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

- `follow_ups_ctl.followup_prompt_id` must exist in `follow_up_prompts_ctl.id` (Critical)
- `follow_up_attempts_ctl.followup_id` must exist in `follow_ups_ctl.id` (Critical)
- Orphaned records should be flagged and investigated (Warning)

---

## Validation Severity Levels

### Critical (Blocking)

Issues that **prevent data from being ingested**. The data pipeline will halt and require immediate attention.

**Examples:**
- Primary key violations (duplicates, NULL values)
- Required field NULL violations
- Foreign key integrity failures
- Invalid data types
- Enum values outside allowed sets
- Timestamp ordering violations

**Action:** Block ingestion, alert on-call engineer via PagerDuty

---

### Warning (Non-blocking)

Issues that are **logged but data is still ingested**. These indicate potential data quality problems that need investigation.

**Examples:**
- Optional field NULL rate > 75%
- Stale records (scheduled_for in past, status=pending)
- Unexpected enum values appearing
- Business rule violations (e.g., consent rate < 90%)
- Status transition anomalies

**Action:** Log issue, send Slack notification to #data-quality channel

---

## Validation Types

### Primary Key Validation

Ensures every record has a unique, non-null identifier.

**Rules:**
- `id` field must be unique across all records
- `id` must not be NULL
- `id` must be valid format (UUID or Integer depending on table)

**Severity:** Critical

---

### NULL Validation

Ensures required fields are populated and tracks NULL rates for all fields.

**Rules:**
- Required fields: NULL percentage must be 0%
- Optional fields: Track NULL percentage for monitoring
- Alert if optional field NULL rate > 75%

**Severity:** Critical for required fields, Warning for high NULL rates in optional fields

---

### Data Type Validation

Ensures fields contain data in the expected format.

**Rules:**
- Boolean fields must be true/false (not string representations)
- UUID fields must match UUID format pattern
- Timestamp fields must parse as valid ISO 8601 timestamps
- Integer fields must be valid integers
- String fields must be valid UTF-8 text

**Severity:** Critical

---

### Categorical Validation

Ensures categorical fields contain only predefined valid values.

**Rules:**
- Value must be in allowed set for the field
- Alert on new unexpected values
- Track distribution of values over time

**Severity:** Critical for unknown values, Warning for new values to review

---

### Foreign Key Validation

Ensures referential integrity between related tables.

**Rules:**
- Foreign key values must exist in the referenced table
- Check for orphaned records
- Maintain relationship integrity across the workflow chain

**Severity:** Critical

---

### Timestamp Validation

Ensures logical ordering and reasonable ranges for time-based fields.

**Rules:**
- `created_at` must be <= current time (allow small clock skew)
- `updated_at` must be >= `created_at`
- `scheduled_for` must be >= `created_at`
- Timestamps must not be more than ±1 year from current time

**Severity:** Critical for ordering violations, Warning for extreme past/future values

---

### Business Rule Validation

Ensures data follows expected business logic and patterns.

**Rules:**
- Status progression follows expected workflow
- Scheduled times are within reasonable ranges
- Consent rates meet minimum thresholds
- Context values match expected patterns

**Severity:** Warning (non-blocking)

---

## Monitoring & Alerting

### Daily Automated Checks

Run after ingestion completes.

**Critical Alerts:**
- **Destination:** PagerDuty → On-call engineer
- **When:** Primary key duplicates, required field NULLs, foreign key failures, pipeline failures

**Warning Alerts:**
- **Destination:** Slack #build-data-alerts channel
- **When:** High NULL rates, stale records, unexpected categorical values, consent rate drops

---

## References

- [Chimera Tables Exploratory Analysis](chimera-tables-exploratory-analysis.md)
- [DATA-1410 Jira Ticket](https://crisistextline.atlassian.net/browse/DATA-1410)
