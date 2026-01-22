# Chimera Tables Exploratory Analysis

**Ticket:** [DATA-1406](https://crisistextline.atlassian.net/browse/DATA-1406)  
**Date:** January 2026  
**Purpose:** Exploratory analysis of Chimera tables for new tables ingestion  
**Analysis Notebook:** `docs/DATA-1613 - Chimera tables Exploration - ALL (1).ipynb`

## Overview

This document provides an exploratory analysis of all Chimera tables to prepare for ingesting new Chimera tables.

**Total Tables Analyzed:** 4 tables

**Note:** The following tables contain synthetic/test data and are excluded from this analysis:
- `callers` - synthetic user data
- `counselors` - synthetic counselor data  
- `queue_entries` - synthetic queue data

---
---

# Table 1: feedback_sampleaff1

**Purpose:** Sample feedback data for affiliate testing

**Data Volume:**
- Files analyzed: 1 of 1 total files
- Records analyzed: 1 record
- Expected total records: 1 record

**Key Insights:**
- Low current volume - early stage data. This is test/sample data only
- Single example record for affiliate "sampleaff1"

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
- Make sure all ID fields are not null

---
---

# Table 2: follow_up_attempts_ctl

**Purpose:** Follow-up attempt records - tracks individual attempts to reach texters

**Data Volume:**
- Files analyzed: 1 of 1 total files
- Records analyzed: 7 records
- Expected total records: 7 records

**Key Insights:**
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
- `notes` column is 100% NULL - this may be expected (optional)
- All attempts currently in "initiated" state
- Foreign key `followup_id` links to follow_ups_ctl table
- Timestamps are consistent (created_at = updated_at for new records)

**Recommendations:**
- Implement foreign key validation: `followup_id` → `follow_ups_ctl.id`
- Monitor status transitions (initiated → completed/failed)
- Track attempt success rates and patterns
- Document `notes` field as optional in schema

---

# Table 3: follow_up_prompts_ctl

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

# Table 4: follow_ups_ctl

**Purpose:** Primary follow-up records - main table for follow-up conversations

**Data Volume:**
- Files analyzed: 6 of 6 total files
- Records analyzed: 60 records
- Expected total records: 60 records

**Key Insights:**
- Low current volume, early stage
- Mix of pending and initiated follow-ups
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
- Alert on stale pending records (scheduled_for in past)
- Monitor matching affiliate_id for new affiliate additions

---

## Summary & Recommendations

### Key Findings

**Follow-ups Tables (Low initial volume):**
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
3. Non-null checks on all primary and foreign keys
4. Status value validation (ensure values are in expected sets)

**Known NULL Fields (Expected):**
- `follow_up_attempts_ctl.notes`: 100% NULL - optional field

**Recommendations:**
1. Track status distributions over time
2. Monitor follow-up completion rates (pending → initiated transition)
3. Alert on unexpected NULL rates in previously complete fields
4. Implement foreign key validation
5. Configure alerts for critical validation failures
