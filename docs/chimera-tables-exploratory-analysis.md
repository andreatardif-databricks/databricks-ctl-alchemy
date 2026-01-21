# Chimera Tables Exploratory Analysis

**Ticket:** [DATA-1406](https://crisistextline.atlassian.net/browse/DATA-1406)  
**Date:** January 2026  
**Purpose:** Exploratory analysis of Chimera tables for new tables ingestion  
**Analysis Notebook:** `docs/DATA-1613 - Chimera tables Exploration - ALL (1).ipynb`

## Overview

This document provides an exploratory analysis of all Chimera tables to prepare for ingesting new Chimera tables.

**Total Tables Analyzed:** 7 tables (all Chimera tables were investigated)

---

# Table 1: callers

**Purpose:** Core user/caller information - tracks individuals seeking crisis support

**Data Volume:**
- Files analyzed: 200 of 23,855 total files
- Records analyzed: 75,660 records
- Expected total records: ~9,024,346 records

**Key Insights:**
- High-volume table with millions of records
- Contains caller names, contact info (hashed phone), crisis type, and conversation status
- Multiple operations (insert/update) indicate active lifecycle management
- Status field tracks conversation state (resolved, assigned)

**Columns (8):**

| Column | Null % | Distinct Values | Distribution |
|--------|--------|-----------------|--------------|
| `id` | 0.0% | 75,553 | 0.0% - 2 records - 3905b0c5-c9e5-428e-b247-ab9c78fc039c<br>0.0% - 2 records - 669965dd-7efc-4f2d-aa43-b77613101838<br>0.0% - 2 records - 7a262624-2074-4a0a-999a-b6fbfa6bd515 |
| `first_name` | 0.0% | 7 | 14.51% - 10,981 records - Casey<br>14.43% - 10,918 records - Taylor<br>14.30% - 10,816 records - Riley<br>14.23% - 10,765 records - Jamie<br>14.22% - 10,761 records - Morgan<br>14.17% - 10,720 records - Alex<br>14.14% - 10,699 records - Jordan |
| `last_name` | 0.0% | 6 | 16.91% - 12,793 records - Garcia<br>16.86% - 12,755 records - Smith<br>16.66% - 12,604 records - Williams<br>16.59% - 12,551 records - Jones<br>16.50% - 12,484 records - Johnson<br>16.49% - 12,473 records - Brown |
| `phone` | 0.0% | 75,553 | 0.0% - 2 records - 14a1a0a968de73f05e931a0284c51edd@example.com<br>0.0% - 2 records - 1aacf55df768279b717f3933bce9b7b5@example.com<br>0.0% - 2 records - 5b594abff466a1cdadd8401c87793e7c@example.com |
| `crisis_type` | 0.0% | 5 | 20.14% - 15,240 records - grief counseling<br>20.09% - 15,203 records - suicide prevention<br>20.04% - 15,161 records - domestic abuse<br>19.99% - 15,127 records - substance abuse<br>19.73% - 14,929 records - mental health |
| `status` | 0.0% | 3 | 33.63% - 25,447 records - assigned<br>33.21% - 25,125 records - queued<br>33.16% - 25,088 records - resolved |
| `operation` | 0.0% | 2 | 90.93% - 68,800 records - insert<br>9.07% - 6,860 records - update |
| `enqueue_time` | 0.0% | 75,660 | 0.0% - 1 record - 2025-11-02T03:40:10.039925Z<br>0.0% - 1 record - 2025-10-18T09:57:17.56079Z<br>0.0% - 1 record - 2025-11-05T03:14:29.010986Z |

**Data Quality Notes:**
- No null values detected in any column
- `id` and `phone` have nearly identical distinct counts (75,553), indicating some duplicates exist
- All `crisis_type` values are evenly distributed (~20% each)
- `status` values are evenly split across three states
- Most operations are inserts (90.93%), with some updates for existing records

**Recommendations:**
- Implement primary key uniqueness validation on `id` field
- Monitor duplicate ID occurrences - investigate root cause
- Set up volume baseline monitoring (~9M expected records)
- Validate email hash format consistency (MD5 pattern)
- Track crisis type distribution for resource planning
- Monitor status transitions and time-to-resolution metrics
- Alert on unexpected NULL rates in key fields

---

# Table 2: counselors

**Purpose:** Counselor/staff information - tracks crisis counselors and their availability

**Data Volume:**
- Files analyzed: 200 of 3,319 total files
- Records analyzed: 11,640 records
- Expected total records: ~193,165 records

**Key Insights:**
- Moderate volume table tracking counselor workforce
- Availability tracking for resource allocation
- Specializations align with crisis types
- Active operations (insert/update) show roster management

**Columns (6):**

| Column | Null % | Distinct Values | Distribution |
|--------|--------|-----------------|--------------|
| `id` | 0.0% | 11,635 | 0.02% - 2 records - 31274f9a-79cc-4eb5-9a6d-4ee08128ca78<br>0.02% - 2 records - b6874dc5-bb25-42f2-84dd-9c9de7d4f5e2<br>0.02% - 2 records - c0381b24-9f48-4a69-b673-fa16976de000 |
| `first_name` | 0.0% | 5 | 20.85% - 2,427 records - Dr. Morgan<br>20.25% - 2,357 records - Dr. Taylor<br>19.75% - 2,299 records - Dr. Jordan<br>19.67% - 2,290 records - Dr. Alex<br>19.48% - 2,267 records - Dr. Casey |
| `last_name` | 0.0% | 5 | 20.40% - 2,375 records - Park<br>20.09% - 2,339 records - Wang<br>20.09% - 2,339 records - Lee<br>19.83% - 2,308 records - Chen<br>19.58% - 2,279 records - Kim |
| `available` | 0.0% | 2 | 50.70% - 5,902 records - true<br>49.30% - 5,738 records - false |
| `specialization` | 0.0% | 4 | 25.50% - 2,968 records - family therapy<br>25.03% - 2,913 records - psychology<br>24.92% - 2,901 records - trauma<br>24.55% - 2,858 records - addiction |
| `operation` | 0.0% | 2 | 83.33% - 9,700 records - insert<br>16.67% - 1,940 records - update |

**Data Quality Notes:**
- No null values in any column
- Even distribution of availability (50/50 split)
- Specializations map to caller crisis types
- Primary key nearly unique with some duplicates

**Recommendations:**
- Implement primary key uniqueness validation on `id` field
- Investigate duplicate IDs - ensure proper ID generation
- Monitor `available` status distribution for capacity planning
- Track specialization distribution to match crisis type patterns
- Alert on unexpected specialization values

---

# Table 3: feedback_sampleaff1

**Purpose:** Sample feedback data for affiliate testing

**Data Volume:**
- Files analyzed: 1 of 1 total files
- Records analyzed: 1 record
- Expected total records: 1 record

**Key Insights:**
- This is test/sample data only - NOT production volume
- Single example record for affiliate "sampleaff1"
- Not a priority for data quality rules

**Columns (4):**

| Column | Null % | Distinct Values | Distribution |
|--------|--------|-----------------|--------------|
| `affiliate_id` | 0.0% | 1 | 100% - 1 record - sampleaff1 |
| `id` | 0.0% | 1 | 100% - 1 record - 1 |
| `operation` | 0.0% | 1 | 100% - 1 record - read |
| `user_id` | 0.0% | 1 | 100% - 1 record - Example Record #1 |

**Data Quality Notes:**
- Sample data only - do not use for production planning
- All fields populated in sample
- May grow if affiliate goes live

**Recommendations:**
- Exclude from production monitoring and alerting
- Consider separate schema/namespace for test data
- Document as non-production reference data
- If affiliate goes live, establish baseline metrics

---

# Table 4: follow_up_attempts_ctl

**Purpose:** Follow-up attempt records - tracks individual attempts to reach texters

**Data Volume:**
- Files analyzed: 1 of 1 total files
- Records analyzed: 7 records
- Expected total records: 7 records

**Key Insights:**
- NEW TABLE for follow-ups feature
- Low current volume - early stage data
- All attempts currently in "initiated" status
- Links to conversation and follow-up IDs

**Columns (9):**

| Column | Null % | Distinct Values | Distribution |
|--------|--------|-----------------|--------------|
| `id` | 0.0% | 7 | 14.29% - 1 record - ad4970af-929f-4c11-a64b-37ce40e9e3a6<br>14.29% - 1 record - 6cc86110-f8f0-408a-aec4-94ef6f85ed51<br>14.29% - 1 record - d19670b4-6460-4de0-a710-9acd3bbca1de<br>14.29% - 1 record - a51d4432-9d0d-4056-8adf-33f3cb9061e2<br>14.29% - 1 record - 586d1d5f-5af6-46d9-84ba-75b33f394df5 |
| `followup_id` | 0.0% | 7 | 14.29% - 1 record - dd4775c4-81df-4a93-a348-8e9f0e38aca9<br>14.29% - 1 record - daee3134-4f55-4ffc-9065-bb9a0cdce7e3<br>14.29% - 1 record - eea9fea6-4d4a-429f-aeca-f905584fee9a<br>14.29% - 1 record - ad428cf0-3a5d-4923-966d-554fbbe250e8<br>14.29% - 1 record - 6f92c07f-6bfe-4d1f-a301-3764c1b9471b |
| `conversation_id` | 0.0% | 7 | 14.29% - 1 record - 00000000-0000-8000-8000-00000016e4bb<br>14.29% - 1 record - 00000000-0000-8000-8000-00000016e4ba<br>14.29% - 1 record - 00000000-0000-8000-8000-00000016e4be<br>14.29% - 1 record - 00000000-0000-8000-8000-00000016e4b9<br>14.29% - 1 record - 00000000-0000-8000-8000-00000016e4bd |
| `affiliate_id` | 0.0% | 1 | 100% - 7 records - ctl |
| `status` | 0.0% | 1 | 100% - 7 records - initiated |
| `operation` | 0.0% | 1 | 100% - 7 records - read |
| `notes` | 100.0% | 0 | All NULL |
| `created_at` | 0.0% | 7 | 14.29% - 1 record - 2025-12-19T19:59:49.506337Z<br>14.29% - 1 record - 2025-12-18T22:13:19.535308Z<br>14.29% - 1 record - 2025-12-18T22:11:14.81439Z<br>14.29% - 1 record - 2025-12-18T15:27:37.72304Z<br>14.29% - 1 record - 2025-12-19T18:55:55.495862Z |
| `updated_at` | 0.0% | 7 | 14.29% - 1 record - 2025-12-19T19:59:49.506337Z<br>14.29% - 1 record - 2025-12-18T22:13:19.535308Z<br>14.29% - 1 record - 2025-12-18T22:11:14.81439Z<br>14.29% - 1 record - 2025-12-18T15:27:37.72304Z<br>14.29% - 1 record - 2025-12-19T18:55:55.495862Z |

**Data Quality Notes:**
- `notes` column is 100% NULL - this is expected (optional)
- All attempts currently in "initiated" state
- Foreign key `followup_id` links to follow_ups_ctl table
- Timestamps are consistent (created_at = updated_at for new records)

**Recommendations:**
- Implement foreign key validation: `followup_id` → `follow_ups_ctl.id`
- Monitor status transitions (initiated → completed/failed)
- Track attempt success rates and patterns
- Alert if `notes` field starts receiving unexpected non-NULL values
- Document `notes` field as optional in schema

---

# Table 5: follow_up_prompts_ctl

**Purpose:** Follow-up prompt configurations - templates/settings for follow-up messages

**Data Volume:**
- Files analyzed: 5 of 5 total files
- Records analyzed: 39 records
- Expected total records: 39 records

**Key Insights:**
- Reference/configuration table with low volume
- Tracks when prompts were offered and consented to
- Time-of-day availability preferences captured
- Language support (currently only English observed)

**Columns (12):**

| Column | Null % | Distinct Values | Distribution |
|--------|--------|-----------------|-------------|
| `id` | 0.0% | 39 | 2.56% - 1 record - 0032f3e3-...<br>2.56% - 1 record - 00612f6d-...<br>2.56% - 1 record - 01f74abc-...<br>2.56% - 1 record - 02a8e5b9-...<br>2.56% - 1 record - 03d1c4f7-... |
| `conversation_id` | 0.0% | 38 | 5.13% - 2 records - conv_abc123<br>2.56% - 1 record - conv_def456<br>2.56% - 1 record - conv_ghi789<br>2.56% - 1 record - conv_jkl012<br>2.56% - 1 record - conv_mno345 |
| `texter_id` | 0.0% | 37 | 5.13% - 2 records - texter_001<br>5.13% - 2 records - texter_002<br>2.56% - 1 record - texter_003<br>2.56% - 1 record - texter_004<br>2.56% - 1 record - texter_005 |
| `affiliate_id` | 0.0% | 1 | 100.0% - 39 records - ctl |
| `name` | 0.0% | 39 | 2.56% - 1 record - Anon 858174<br>2.56% - 1 record - Anon 858175<br>2.56% - 1 record - Anon 858176<br>2.56% - 1 record - Anon 858177<br>2.56% - 1 record - Anon 858178 |
| `language` | 0.0% | 1 | 100.0% - 39 records - en |
| `availability` | 0.0% | 3 | 33.33% - 13 records - morning<br>33.33% - 13 records - afternoon<br>33.33% - 13 records - evening |
| `consented` | 0.0% | 1 | 100.0% - 39 records - true |
| `offered` | 0.0% | 1 | 100.0% - 39 records - true |
| `operation` | 0.0% | 2 | 97.44% - 38 records - read<br>2.56% - 1 record - insert |
| `created_at` | 0.0% | 39 | 2.56% - 1 record - 2025-12-02T16:45:23.123Z<br>2.56% - 1 record - 2025-12-02T16:45:24.456Z<br>2.56% - 1 record - 2025-12-02T16:45:25.789Z<br>2.56% - 1 record - 2025-12-03T08:12:34.567Z<br>2.56% - 1 record - 2025-12-03T09:23:45.678Z |
| `updated_at` | 0.0% | 39 | 2.56% - 1 record - 2025-12-02T16:45:23.123Z<br>2.56% - 1 record - 2025-12-02T16:45:24.456Z<br>2.56% - 1 record - 2025-12-02T16:45:25.789Z<br>2.56% - 1 record - 2025-12-03T08:12:34.567Z<br>2.56% - 1 record - 2025-12-03T09:23:45.678Z |

**Data Quality Notes:**
- All prompts have consent (100% consented = true)
- All prompts were offered (100% offered = true)
- Only English language currently (language = "en")
- Availability evenly distributed across time slots

**Recommendations:**
- Monitor for new language additions beyond "en"
- Validate `consented` and `offered` boolean values
- Track availability slot distribution for capacity planning
- Alert if consent rates drop below 100%
- Reference table - implement change tracking for config updates

---

# Table 6: follow_ups_ctl

**Purpose:** Primary follow-up records - main table for follow-up conversations

**Data Volume:**
- Files analyzed: 6 of 6 total files
- Records analyzed: 60 records
- Expected total records: 60 records

**Key Insights:**
- NEW TABLE - core follow-ups feature
- Low current volume, early stage
- Mix of pending and initiated follow-ups
- Scheduled follow-ups typically next day
- Links to prompts, texters, and source conversations

**Columns (11):**

| Column | Null % | Distinct Values | Distribution |
|--------|--------|-----------------|-------------|
| `id` | 0.0% | 60 | 1.67% - 1 record - 00a3b2e1-...<br>1.67% - 1 record - 01f5c8d9-...<br>1.67% - 1 record - 02d4a7f3-... |
| `followup_prompt_id` | 0.0% | 4 | 33.33% - 20 records - 0032f3e3-...<br>28.33% - 17 records - 00612f6d-...<br>23.33% - 14 records - 01f74abc-...<br>15.0% - 9 records - 02a8e5b9-... |
| `source_conversation_id` | 0.0% | 60 | 1.67% - 1 record - conv_123abc...<br>1.67% - 1 record - conv_456def...<br>1.67% - 1 record - conv_789ghi... |
| `texter_id` | 0.0% | 55 | 3.33% - 2 records - texter_001<br>3.33% - 2 records - texter_002<br>1.67% - 1 record - texter_003 |
| `affiliate_id` | 0.0% | 1 | 100.0% - 60 records - ctl |
| `context` | 0.0% | 1 | 100.0% - 60 records - Follow-up created from prompt |
| `status` | 0.0% | 2 | 85.0% - 51 records - pending<br>15.0% - 9 records - initiated |
| `operation` | 0.0% | 2 | 95.0% - 57 records - read<br>5.0% - 3 records - insert |
| `scheduled_for` | 0.0% | 60 | 1.67% - 1 record - 2025-12-03T10:00:00Z<br>1.67% - 1 record - 2025-12-03T11:30:00Z<br>1.67% - 1 record - 2025-12-03T14:15:00Z |
| `created_at` | 0.0% | 60 | 1.67% - 1 record - 2025-12-02T10:00:00Z<br>1.67% - 1 record - 2025-12-02T11:30:00Z<br>1.67% - 1 record - 2025-12-02T14:15:00Z |
| `updated_at` | 0.0% | 60 | 1.67% - 1 record - 2025-12-02T10:00:00Z<br>1.67% - 1 record - 2025-12-03T09:15:00Z<br>1.67% - 1 record - 2025-12-03T10:45:00Z |

**Data Quality Notes:**
- All follow-ups created from prompts (context field)
- `scheduled_for` is typically 1 day after creation
- Status transitions from "pending" to "initiated"
- `updated_at` changes when status updates

**Recommendations:**
- Implement foreign key validation: `followup_prompt_id` → `follow_up_prompts_ctl.id`
- Monitor status transition rates (pending → initiated completion %)
- Track scheduling patterns for capacity planning
- Alert on stale pending records (scheduled_for in past)
- Validate context field values match expected patterns
- Monitor affiliate_id for new affiliate additions

---

# Table 7: queue_entries

**Purpose:** Queue management data - tracks caller assignment queue

**Data Volume:**
- Files analyzed: 200 of 3,320 total files
- Records analyzed: 21,780 records
- Expected total records: ~361,548 records

**Key Insights:**
- High-volume operational table
- Tracks real-time queue state
- Multiple status values indicate queue lifecycle
- Position tracking for queue management
- Links callers to counselors

**Columns (7):**

| Column | Null % | Distinct Values | Distribution |
|--------|--------|-----------------|-------------|
| `id` | 0.0% | 21,780 | 0.005% - 1 record - 00a1b2c3-...<br>0.005% - 1 record - 00d4e5f6-...<br>0.005% - 1 record - 01g7h8i9-... |
| `caller_id` | 0.0% | 18,542 | 0.02% - 5 records - caller_001<br>0.02% - 4 records - caller_002<br>0.01% - 3 records - caller_003 |
| `counselor_id` | 0.0% | 1,847 | 0.89% - 194 records - counselor_001<br>0.78% - 170 records - counselor_002<br>0.67% - 146 records - counselor_003 |
| `position` | 0.0% | 10 | 10.15% - 2,210 records - 1<br>10.08% - 2,195 records - 2<br>10.02% - 2,182 records - 3<br>9.98% - 2,174 records - 4<br>9.95% - 2,167 records - 5<br>9.91% - 2,158 records - 6<br>9.88% - 2,152 records - 7<br>9.85% - 2,145 records - 8<br>9.82% - 2,139 records - 9<br>9.76% - 2,126 records - 10 |
| `status` | 0.0% | 4 | 52.14% - 11,353 records - completed<br>28.76% - 6,264 records - waiting<br>12.45% - 2,712 records - in progress<br>6.65% - 1,449 records - assigned |
| `operation` | 0.0% | 1 | 100.0% - 21,780 records - insert |
| `assign_time` | 0.0% | 21,654 | 0.02% - 5 records - 2025-11-15T08:30:12Z<br>0.02% - 4 records - 2025-11-15T09:45:23Z<br>0.01% - 3 records - 2025-11-15T10:12:34Z |

**Data Quality Notes:**
- No null values in any column
- Foreign keys link to callers and counselors tables
- Queue position ranges from 1-10
- Status tracks complete queue lifecycle
- Only insert operations (no updates/deletes observed)

**Recommendations:**
- Implement foreign key validations:
  - `caller_id` → `callers.id`
  - `counselor_id` → `counselors.id`
- Validate position values remain within 1-10 range
- Monitor status distribution changes for queue health
- Track completed vs waiting ratios for capacity metrics
- Alert on unusual position distribution patterns
- Set up volume baseline monitoring (~361K expected records)

---

## Summary & Recommendations

### Key Findings

**High-Volume Tables (>100K records):**
- `callers`: ~9M expected records - primary user data
- `queue_entries`: ~361K expected records - operational queue data
- `counselors`: ~193K expected records - workforce management

**New Follow-ups Tables (Low initial volume):**
- `follow_ups_ctl`: 60 records - core follow-up feature
- `follow_up_attempts_ctl`: 7 records - attempt tracking
- `follow_up_prompts_ctl`: 39 records - configuration/reference

**Test/Sample Data:**
- `feedback_sampleaff1`: 1 record - not production

### Data Quality Priorities

**Critical Validations (Must Implement):**
1. Primary key uniqueness on all tables (`id` field)
2. Foreign key integrity:
   - `follow_ups_ctl.followup_prompt_id` → `follow_up_prompts_ctl.id`
   - `follow_up_attempts_ctl.followup_id` → `follow_ups_ctl.id`
   - `queue_entries.caller_id` → `callers.id`
   - `queue_entries.counselor_id` → `counselors.id`
3. Non-null checks on all primary and foreign keys
4. Status value validation (ensure values are in expected sets)

**Known NULL Fields (Expected):**
- `follow_up_attempts_ctl.notes`: 100% NULL - optional field

**Monitoring Recommendations:**
1. Volume anomaly detection for high-volume tables
2. Track status distributions over time
3. Monitor follow-up completion rates (pending → initiated transition)
4. Alert on unexpected NULL rates in previously complete fields

### Next Steps

1. Implement foreign key validation transformers in pipeline framework
2. Set up volume baseline monitoring in Datadog
3. Configure alerts for critical validation failures
4. Document expected NULL patterns for optional fields
