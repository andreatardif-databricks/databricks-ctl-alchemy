This README outlines the Stage 1 architecture for the Alchemer data ingestion pipeline. It details how data is extracted from the Alchemer API, landed in Databricks Volumes (S3), and subsequently processed into Delta tables.

---

# Alchemer Data Ingestion: Stage 1 Pipeline

## Overview

This pipeline performs an incremental, high-performance extraction of survey data from the **Alchemer API v5**. It is designed to handle high volumes (hundreds of thousands of records) by using a combination of **Parallel Threading**, **Micro-Batching**, and **Watermarking**.

### High-Level Architecture

The data flow follows a multi-step approach:

1. **Extraction:** Python scripts in Databricks use `ThreadPoolExecutor` to call Alchemer API endpoints in parallel.
2. **Landing (Raw):** Data is written as JSON files to **Unity Catalog Volumes**    
3. **Snapshot (Backup):** Specific `run_id` folders are snapshotted to a Silver Volume for historical recovery.
4. **Delta Loading:** A JSON reader (Auto Loader) consumes the Volume files to populate **Bronze/Silver Delta tables**.

---

## Technical Approach

### 1. Ingestion to Volumes (S3)

The current script implements a "Dump to Volume" strategy. Instead of writing directly to a database, we land the raw API response as JSON files.

* **Parallel Extraction:** We split ~160+ surveys into batches (e.g., 15 surveys per batch). Each batch is processed using `MAX_WORKERS` threads to minimize total runtime.
* **Dual-Write Strategy:** To save API calls, when we fetch a `Response`, we simultaneously extract its `Response Details` (answers). Both are saved to their respective folders in one pass.
* **Watermarking:** To prevent duplicate data, the script queries the existing Delta table to find the `max(date_submitted)`. It only requests records newer than this timestamp from the API.
* **Micro-Batching & Memory Management:** For high-volume surveys (300k+ detail rows), the script breaks the Python list into 50,000-row "chunks" before calling `spark.createDataFrame`. This avoids Serverless memory limits and "Result Size Exceeded" errors.

### 2. S3 to Delta Approach (The "JSON Reader")

Once data is safely in the Volume, we move it to Delta tables using the following logic:

* **Auto Loader (cloudFiles):** We use Spark's `cloudFiles` format to incrementally detect new JSON files in the Volume.
* **CDC Flow:** A "Change Data Capture" logic is applied. If a survey response is updated in Alchemer, the pipeline captures the change and updates the corresponding row in the Silver Delta table.
* **PR Raised:** A Pull Request has been raised for the `json_reader` module which automates this secondary stage.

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
| **Stage 2** | Databricks Pipeline (SQL/DLT) | Bronze/Silver Delta | JSON Reader parses Volume files into structured tables. |
| **Cleanup** | Python `dbutils.fs` | Volume | Removes old `run_id` folders after snapshotting. |

---

### Maintenance Notes

* **Legacy Filtering:** Surveys with IDs < 4,500,000 are skipped as they are archival and slow down the API.
* **Timeouts:** A hard 60s timeout per batch is implemented to prevent "Zombie Threads" from hanging the entire job. 

### Key Performance & Stability Improvements

The Stage 1 pipeline was re-engineered to move away from basic loops to a production-grade ETL process. Key improvements include:

#### 1. Combined API Payload 

* **Old Way:** Two separate API calls—one for Response headers and one for Response Details (answers). This doubled the network latency and API credit consumption.
* **New Way:** Utilizing the `survey_data` object within the `/surveyresponse` endpoint. We now perform a **single call** to fetch the header and then use a Python "Dual-Extraction" logic to split the data into two separate internal accumulators.
* **Impact:** 50% reduction in API calls and significantly faster execution for high-volume surveys.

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

#### 3. Intelligent Legacy Filtering

* **Optimization:** Surveys are filtered by ID threshold (e.g., `ID > 4500000`).
* **Impact:** Prevents the system from wasting resources on archived/legacy surveys that no longer receive responses but are slow to query on the Alchemer backend.

---

### Folder Structure within Volumes

The data is landed in a hierarchical structure to support the **JSON Reader (Auto Loader)**:

```text
alchemer/
  ├── response/
  │    └── YYYYMMDD_HHMMSS/  <-- Snapshot of Response Headers
  ├── response_detail/
  │    └── YYYYMMDD_HHMMSS/  <-- Snapshot of Response Answers
  ├── survey/
  │    └── YYYYMMDD_HHMMSS/  <-- Survey Metadata
  └── question/
       └── YYYYMMDD_HHMMSS/  <-- Question Definitions

```

---

### Next Steps

* **S3 to Delta:** The PR for the `json_reader` is active. This will use `cloudFiles` to move this data into the Bronze layer.
* **Redpanda Integration:** Exploring the use of Redpanda as a buffer for high-frequency survey webhooks to move toward a real-time "Streaming" architecture.
