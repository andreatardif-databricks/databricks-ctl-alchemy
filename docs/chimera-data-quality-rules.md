# Chimera Data Quality Rules

**Ticket:** [DATA-1410](https://crisistextline.atlassian.net/browse/DATA-1410)  
**Purpose:** Document data quality rules and expectations for Chimera data ingestion  

## Overview

This document defines the data quality rules for Chimera data transformation and ingestion. These rules ensure data integrity, consistency, and reliability for downstream analytics, AI applications, and research & insights teams.

This is an extensible document that may grow as we ingest more data sources.

---

## Data Quality Framework

### Validation Levels

1. **Critical (Blocking):** Issues that prevent data from being ingested
2. **Warning (Non-blocking):** Issues that are logged but data is ingested
3. **Informational:** Can be tracked for monitoring but no action required

---

## Universal Validation Rules (All Tables)

These rules apply to **every table** in the Chimera data pipeline.

### 1. Primary Key Validation

Primary key must be unique and not NULL, applies for all tables with `id` column

**Validation:**
- `id` must be unique (no duplicates)
- `id` must not be NULL

**Severity:** Critical (Blocking)

---

### 2. No Full-Row Duplicates

No full-row duplicates allowed

**Severity:** Warning (Log and investigate)

---

### 3. Required Field Completeness

Columns marked as required must not have NULL values

**Applies to:** All non-nullable columns

**Validation:**
- NULL percentage must be 0% for required fields
- Track NULL percentage for all columns

**Severity:** Critical for required fields, Warning for optional fields with high NULL rate

---

### 4. Schema Consistency

Schema must match expected column definitions

**Applies to:** All tables

**Validation:**
- All expected columns must exist

**Severity:** Critical

---

## Data Type-Specific Validation Rule

### Boolean Fields

**Applies to:** `available`, `consented`, `offered`, `is_*` columns

**Validations:**
- Must be true/false
- Must not be NULL (if required)

---

### Categorical Fields

**Applies to:** `status`, `availability` columns

**Validations:**
- Must be in predefined allowed values
- Alert on new unexpected values

---

### Foreign Key Fields

**Applies to:** Columns ending in `_id` that reference other tables

**Validations:**
- Must not be NULL (if required)
- Must exist in referenced table (referential integrity)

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
- `created_at`: must be <= updated_at (Critical)
- `updated_at`: must be valid timestamp (Critical)
- `notes`: may be NULL (Informational)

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
- `created_at`: must be valid timestamp (Critical)
- `updated_at`: must be valid timestamp (Critical)
- `consented`: alert if rate drops below 90% (Warning)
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
- `context`: currently all records have "Follow-up created from prompt" (Informational)

---

## Excluded Tables (Synthetic Data)

The following tables contain synthetic/test data and are **excluded** from production data quality rules:

- `callers` - Synthetic user data
- `counselors` - Synthetic counselor data  
- `queue_entries` - Synthetic queue data

Used for load testing and development only, not production data.

---

## General Data Quality Rules

### Primary Key Rules (All Tables)

**Critical Rules:**
- Primary key (`id` field) must be unique across all records
- Primary key must not be NULL
- Primary key must be a valid UUID format (if applicable)

**Action on Violation:****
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

## Exclusions & Exceptions

### Synthetic Data Tables

The following tables contain synthetic/test data and are **excluded** from production data quality rules:

- `callers` - Synthetic user data for testing
- `counselors` - Synthetic counselor data for testing
- `queue_entries` - Synthetic queue data for testing

Used for load testing and development only, not production data.

---

### Alert Severity Levels

**Critical Alerts (Page On-Call):**
- Primary key duplicates detected
- Required field NULL violations (>0%)
- Foreign key integrity failures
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
- Schema changes (unexpected columns)

---

## References

- [Chimera Tables Exploratory Analysis](./chimera-tables-exploratory-analysis.md)
- [Wakanda Data Pipeline - CTL Prod Metadata](https://github.com/CrisisTextLine/wakanda-data-pipeline/blob/main/etl-jobs/docs/data-assets-metadata-ctl-prod.md)
- [DATA-1410 Jira Ticket](https://crisistextline.atlassian.net/browse/DATA-1410)

---
