
---

This README outlines the Stage 1 and Stage 2 architecture for the Alchemer data ingestion pipeline. It details how data is extracted from the Alchemer API, landed in Databricks Volumes (S3), and subsequently processed into Delta tables.

---

## Table of Contents

1. [Alchemer Data Ingestion](#alchemer-data-ingestion)
  - [Overview](#overview)
  - [High-Level Architecture](#high-level-architecture)
2. [Technical Approach](#technical-approach)
  - [Ingestion to Volumes (S3)](#1-ingestion-to-volumes-s3)
  - [S3 to Delta Approach](#2-s3-to-delta-approach-the-json-reader)
3. [Redpanda Data Movement Approach](#redpanda-data-movement-approach)
4. [Summary of Current Workflow](#summary-of-current-workflow)
5. [Troubleshooting Guide](#troubleshooting-guide)
6. [Alchemer Stage 1: Pipeline Logic](#alchemer-stage-1-pipeline-logic)
7. [Alchemer Stage 2: Bronze Ingestion Logic](#alchemer-stage-2-bronze-ingestion-logic)
8. [Next Steps](#next-steps)

---

# Alchemer Data Ingestion

## Overview

This pipeline performs an incremental, high-performance extraction of survey data from the **Alchemer API v5**. It is designed to handle high volumes (hundreds of thousands of records) by using a combination of **Parallel Threading**, **Micro-Batching**, and **Watermarking**.

### High-Level Architecture

The data flow follows a multi-step approach:

1. **Extraction:** Python scripts in Databricks use `ThreadPoolExecutor` to call Alchemer API endpoints in parallel. ([Stage 1 Notebook Code](https://dbc-54cc3f2b-a776.cloud.databricks.com/editor/notebooks/2667262265459122?o=3962263658962859))
2. **Landing (Raw):** Data is written as JSON files to **Unity Catalog Volumes**    
3. **Snapshot (Backup):** Specific `run_id` folders are snapshotted to a Silver Volume for historical recovery.
4. **Delta Loading:** A JSON reader (Auto Loader) consumes the Volume files to populate **Bronze/Silver Delta tables**. ([Stage 2 JSON Reader PR](https://github.com/CrisisTextLine/alchemy/pull/99))

---

## Technical Approach

### 1. Ingestion to Volumes (S3)

The current script implements a "Dump to Volume" strategy. Instead of writing directly to a database, we land the raw API response as JSON files.

* **API Endpoints:** The pipeline reads from the Alchemer Survey API to populate the following four JSON files: `survey`, `question`, `response`, and `response_detail`.

### 2. S3 to Delta Approach (The "JSON Reader")

Once data is safely in the Volume, we move it to Delta tables using the following logic:

* **Auto Loader (cloudFiles):** We use Spark's `cloudFiles` format to incrementally detect new JSON files in the Volume.
* **CDC Flow:** A "Change Data Capture" logic is applied. If a survey response is updated in Alchemer, the pipeline captures the change and updates the corresponding row in the Silver Delta table.
* **PR Raised:** A Pull Request has been raised for the `json_reader` module which automates this secondary stage. ([Stage 2 Code PR](https://github.com/CrisisTextLine/alchemy/pull/99))

---

## Redpanda Data Movement Approach

As part of our modern data architecture, we are evaluating **Redpanda** (a Kafka-compatible streaming platform) for real-time event movement.

* **Streaming vs. Batch:** While the current Python script is a scheduled "Incremental Batch" job, the Redpanda approach would allow for **Push-based** real-time ingestion if Alchemer Webhooks are utilized.
* **Decoupling:** Redpanda acts as a fault-tolerant transaction log, decoupling the API extraction from the Delta Lake ingestion, providing higher reliability during peak loads.

---

## Summary of Current Workflow

| Phase | Tool | Destination | Description |
| --- | --- | --- | --- |
| **Stage 1** | Databricks Notebook (Python) | UC Volume (S3) | Incremental dump of raw JSON by `run_id`. |
| **Stage 2** | Databricks Pipeline (DLT) | Bronze/Silver Delta | JSON Reader parses Volume files into structured tables. |

---

### Troubleshooting Guide
If survey batch processing exceeds one hour, consider tuning the following paramters in notebook:
* **Legacy Filtering:** Surveys with IDs < 4,500,000 are skipped as they are archival and slow down the API.
* **Timeouts:** A hard 60s timeout per batch is implemented to prevent "Zombie Threads" from hanging the entire job. 

### Alchemer Stage 1: Pipeline Logic
The Stage 1 pipeline utilizes a Databricks notebook to ingest data from the Alchemer API into the Volume (Raw) layer. The logic is optimized for API efficiency and incremental loading.

#### 1. Combined API Payload 

* Two separate API calls—one for Response headers and one for Response Details (answers). This doubled the network latency and API credit consumption.
* Utilizing the `survey_data` object within the `/surveyresponse` endpoint. We now perform a **single call** to fetch the header and then use a Python "Dual-Extraction" logic to split the data into two separate internal accumulators.
* 50% reduction in API calls and significantly faster execution for high-volume surveys.

#### 2. Watermarking
We use a Dynamic Watermarking strategy for the initial load from the API to Bronze tables(Volume). - Lower Bound (last_datesubmitted):
This is dynamically retrieved by running SELECT MAX(date_submitted) FROM response_bronze_table for the specific survey.
Fallback: If the table is empty or the survey is new, it defaults to 1970-01-01 00:00:00.

- Upper Bound (time_now)
This is captured at the exact start of the script execution.
It ensures a fixed window for the duration of the job, preventing data overlap or skipping records that might be submitted while the script is actively running.

API Filtering

These values are injected into the Alchemer API request parameters.

Upper Filter: filter[operator][0] is set to < using the time_now value.

Lower Filter: filter[operator][1] is set to > using the last_datesubmitted value.

* **Impact:** The API only returns "Delta" data (new responses since the last run), drastically reducing the volume of data moved across the network daily.
note: Watermarking only for response and response_detail tables 

#### 3. Execution & Scalability
The notebook is designed to handle high volumes of surveys across various entities (survey, question, response, response_detail).

Entity Mapping: A centralized ENTITY_MAP defines the folder structure, API endpoints, and required schema columns for each target.

Parallel Processing: * Batching: Surveys are divided into batches (default size: 15).

Multi-threading: Uses ThreadPoolExecutor with a MAX_WORKERS setting to fetch data for multiple surveys concurrently within each batch.

Hard Timeout: A 60-second safety timeout is implemented per batch to prevent the job from hanging on stalled API responses.

Resource Management: Explicit garbage collection (gc.collect()) and time.sleep(1) are used between batches to maintain driver stability during high-volume writes.

#### 4. Data Writing
Format: Data is written to the Volume layer in JSON format.

Partitioning: Data is organized by entity/timestamp_folder/.

Optimization: The script uses .coalesce(1) before writing to avoid the creation of thousands of small files, which improves downstream read performance in the Bronze layer.

---

#### Folder Structure within Volumes

The data is landed in a hierarchical structure to support the **JSON Reader (Auto Loader)**:

```text
alchemer/
  ├── response/
  │    └── YYYYMMDD_HHMMSS/  <-- Snapshot of Response 
  ├── response_detail/
  │    └── YYYYMMDD_HHMMSS/  <-- Snapshot of Response Answers
  ├── survey/
  │    └── YYYYMMDD_HHMMSS/  <-- Survey Metadata
  └── question/
       └── YYYYMMDD_HHMMSS/  <-- Question Definitions

```
### Alchemer Stage 2: Bronze Ingestion Logic
The Stage 2 pipeline handles the movement of raw JSON data from the Volume (Landing) layer to managed Delta Lake tables in the Bronze and Silver layer. This stage utilizes Databricks Auto Loader and a Merge-based loading pattern.

#### 1. Data Ingestion (JSON Auto Loader)
The pipeline uses the Spark cloudFiles source to incrementally process new JSON files arriving in the Volume layer.

Schema Inference: Auto Loader automatically detects the schema of the JSON files. It is configured to handle schema evolution, ensuring that if Alchemer adds new fields to the API payload, the pipeline does not break.

Checkpointing: Individual checkpoints are maintained for each entity (Survey, Question, Response, Response Detail). This ensures that the pipeline only processes files that have arrived since the last successful run, providing Exactly-Once semantics.

#### 2. The Merge Loader (Idempotency)
To prevent duplicate records (which can occur due to API retries or overlapping job runs), the pipeline uses a MERGE INTO (Upsert) strategy instead of a simple append.

Deduplication Key: * For response: Merged on survey_id and response_id.

For response_detail: Merged on survey_id, response_id, and question_id.

Logic:

WHEN MATCHED: Updates existing records if the source data has changed (e.g., a "Partial" response status changing to "Complete").

WHEN NOT MATCHED: Inserts new records into the Delta table.

#### 3. Silver Refinement (PII Redaction)
While Bronze stores every answer (response_detail table) exactly as received, the Silver layer applies a transformers_extend pipeline to ensure compliance with data privacy standards before the data is exposed to analysts. The pipeline implements a Dynamic Redaction rule on the value column (which contains the actual survey answers) for response_detail table. This prevents sensitive free-text information from leaking into downstream reports.

Redaction is triggered only for question types that are high-risk for containing PII:
- TEXTBOX & ESSAY: These are open-ended fields where users often type names, addresses, or emails.
- _OTHER$ (Regex): This targets "Other" fill-in-the-blank options (e.g., RADIO_OTHER, CHECKBOX_OTHER), which are also open-text in nature.
The Transformation: * If the condition is met, the original answer is replaced with the string [redacted].

---

### Next Steps

* **S3 to Delta:** The PR for the `json_reader` is active. This will use `cloudFiles` to move this data into the Bronze/Silver layer.
* **Redpanda Integration:** Exploring the use of Redpanda as a buffer for high-frequency survey webhooks to move toward a real-time "Streaming" architecture.

