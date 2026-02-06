import concurrent.futures
import logging
import threading
import time
from datetime import datetime

import requests
from delta.tables import DeltaTable
from pyspark.dbutils import DBUtils
from pyspark.sql import DataFrame, Row
from pyspark.sql import functions as F

from pipeline_framework.reader.base_reader import BaseReader

logger = logging.getLogger("AlchemerReader")


class AlchemerAPIReader(BaseReader):
    def __init__(self, config):
        self.config = config
        self.spark = config.spark
        dbutils = DBUtils(config.spark)
        # Access through the new nested object
        api_cfg = config.api_config

        self.api_token = dbutils.secrets.get(
            scope=api_cfg.api_scope, key=api_cfg.api_token
        )

        # Secret Management
        self.api_secret = dbutils.secrets.get(
            scope=api_cfg.api_scope, key=api_cfg.api_secret
        )
        self.api_scope = api_cfg.api_scope
        # VALIDATE FIRST
        if not getattr(config, "alchemer_entity", None):
            raise ValueError(
                f"alchemer_entity still missing for table: {getattr(config, 'table', 'unknown')}"
            )
        self.entity = config.alchemer_entity.lower()
        self.base_url = api_cfg.api_base_url
        self.survey_ids = getattr(config, "target_surveys", [])

        # Rate Limiting Config
        self.max_calls_per_min = getattr(config, "max_calls", 200)
        self.call_count = 0
        self.last_reset_time = time.time()
        self.lock = threading.Lock()

        self.params = {
            "api_token": self.api_token,
            "api_token_secret": self.api_secret,
            "resultsperpage": 100,
        }

        if not self.survey_ids:
            logger.info("Fetching all survey IDs from account...")
            self.survey_ids = self._get_all_survey_ids()

    def _get_all_survey_ids(self):
        """Fetches all active survey IDs from the Alchemer account using pagination."""
        all_ids = []
        page = 1

        while True:
            # The base_url for the list of surveys is the root /survey endpoint
            # We use _make_request to benefit from your new throttle and retry logic
            data = self._make_request(self.base_url, extra={"page": page})

            surveys = data.get("data", [])
            for survey in surveys:
                all_ids.append(str(survey["id"]))

            total_pages = data.get("total_pages", 1)
            if page >= total_pages:
                break
            page += 1

        logger.info(f"Successfully retrieved {len(all_ids)} survey IDs.")
        return all_ids

    @classmethod
    def get_max_column_value(cls, spark, table_nm, column_nm, condition=None):
        """Dynamic watermark fetcher"""
        try:
            if not spark.catalog.tableExists(table_nm):
                return None
            df = spark.read.table(table_nm)
            if condition:
                for cond in condition:
                    df = df.filter(F.col(cond["field"]) == cond["value"])
            if df.isEmpty():
                return None
            return df.select(F.max(column_nm)).collect()[0][0]
        except Exception as e:
            logger.warning(f"Watermark lookup failed for {table_nm}: {e}")
            return None

    def _throttle(self):
        """Proactive rate limiting logic (Step 2)"""
        with self.lock:
            current_time = time.time()
            if current_time - self.last_reset_time > 60:
                self.call_count = 0
                self.last_reset_time = current_time

            if self.call_count >= self.max_calls_per_min:
                sleep_time = 60 - (current_time - self.last_reset_time)
                if sleep_time > 0:
                    logger.warning(
                        f"Rate limit reached. Sleeping for {sleep_time:.2f}s"
                    )
                    time.sleep(sleep_time)
                    self.call_count = 0
                    self.last_reset_time = time.time()

            self.call_count += 1

    def _make_request(self, url, extra=None):
        self._throttle()  # Apply proactive throttling
        params = {**self.params, **(extra or {})}

        for attempt in range(5):
            try:
                r = requests.get(url, params=params, timeout=120)
                if r.status_code == 429:
                    wait = int(r.headers.get("Retry-After", 10 * (attempt + 1)))
                    time.sleep(wait)
                    continue
                r.raise_for_status()
                return r.json()
            except Exception:
                # Fixed E701: Multiple statements on one line
                if attempt == 4:
                    raise
                time.sleep(5 * (attempt + 1))

    def _convert_batch_to_streaming(self, batch_df, ddl_schema):
        """
        Convert batch dataframe into streaming dataframe with checkpointing.
        """
        # Define paths
        base_path = f"/Volumes/ctl_external_contractors_v4c_silver/chimeradb/external_libraries/temp_alchemer/{self.config.table}/{self.entity}"
        temp_path = f"{base_path}"
        checkpoint_path = f"{base_path}/checkpoints"

        # Initialize the Delta table if it doesn't exist
        if not DeltaTable.isDeltaTable(self.spark, temp_path):
            batch_df.limit(0).write.format("delta").mode("overwrite").save(temp_path)

        # Write batch data to temp delta location
        (
            batch_df.write.format("delta")
            .mode("append")
            .option("mergeSchema", "true")
            .save(temp_path)
        )

        # 4. Return streaming read with checkpointing
        stream_df = (
            self.spark.readStream.format("delta")
            .option("checkpointLocation", checkpoint_path)  # Added checkpointing
            .load(temp_path)
        )

        return stream_df

    def read(self) -> DataFrame:
        """Main read logic with incremental loading and threading"""
        upd_ts = datetime.now().astimezone()
        # Incremental Load Logic
        # In a real scenario, retrieve this from a watermark table or config
        # last_run_date = getattr(self.config, "last_run_date", "1970-01-01 00:00:00")
        time_now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        DEFAULT_TIMESTAMP = "1970-01-01 00:00:00"
        # Build the correct table path from your YAML config
        # ctl_external_contractors_v4c_bronze.chimeradb.bronze_alchemer_response
        api_cfg = self.config.api_config
        resp_table = (
            f"{api_cfg.api_catalog}.{api_cfg.api_schema}.shradha_alchemer_response"
        )

        survey_rows, question_rows, response_rows, detail_rows = [], [], [], []
        row_lock = threading.Lock()  # Thread-safe data aggregation

        for sid in self.survey_ids:
            logger.info(f"Processing survey {sid}")
            # Get Watermark per Survey
            last_dt = self.get_max_column_value(
                self.spark,
                resp_table,
                "date_submitted",
                [{"field": "survey_id", "operator": "=", "value": sid}],
            )
            if last_dt is None:
                last_dt = DEFAULT_TIMESTAMP
            elif isinstance(last_dt, datetime):
                last_dt = last_dt.strftime("%Y-%m-%d %H:%M:%S")
            # Metadata call
            meta = self._make_request(f"{self.base_url}/{sid}").get("data", {})
            stats = meta.get("statistics") or {}
            # Create a lookup map for question types from the metadata
            # We do this once per survey ID
            question_type_map = {}
            pages = meta.get("pages", [])
            for page in pages:
                questions = page.get("questions", [])
                for q in questions:
                    q_id = str(q.get("id"))
                    # Alchemer usually provides 'type' (e.g., 'radio', 'textbox')
                    q_type = q.get("type", "unknown")
                    question_type_map[q_id] = q_type
            # Process Survey/Questions (Serial for simplicity, metadata is small)
            if self.entity == "survey":
                # Ensure all 11 fields defined in your YAML schema are present in the Row
                survey_rows.append(
                    Row(
                        survey_id=str(sid),  # 1
                        title=meta.get("title"),  # 2
                        status=meta.get("status"),  # 3
                        created_on=meta.get("created_on"),  # 4
                        modified_on=meta.get("modified_on"),  # 5
                        stat_complete=int(stats.get("Complete", 0)),  # 6
                        stat_partial=int(stats.get("Partial", 0)),  # 7
                        stat_test=int(stats.get("TestData", 0)),  # 8
                        stat_deleted=int(stats.get("Deleted", 0)),  # 9
                        stat_disqualified=int(stats.get("Disqualified", 0)),  # 10
                        load_ts=upd_ts,  # 11
                    )
                )

            # Filtered Response fetching with ThreadPool
            resp_url = f"{self.base_url}/{sid}/surveyresponse"

            # Incremental Filter Params
            incremental_params = {
                "filter[field][0]": "datesubmitted",
                "filter[operator][0]": ">",
                "filter[value][0]": last_dt,
                "filter[field][1]": "datesubmitted",
                "filter[operator][1]": "<",
                "filter[value][1]": time_now,
            }

            first_page = self._make_request(resp_url, extra=incremental_params)
            total_pages = first_page.get("total_pages", 0)

            with concurrent.futures.ThreadPoolExecutor(max_workers=10) as executor:
                futures = []
                for p in range(1, total_pages + 1):
                    time.sleep(0.2)  # Small delay to avoid burst
                    page_params = {**incremental_params, "page": p}
                    futures.append(
                        executor.submit(self._make_request, resp_url, page_params)
                    )

                for future in concurrent.futures.as_completed(futures):
                    data = future.result().get("data", [])
                    with row_lock:  # Lock during list extension
                        for r in data:
                            rid = str(r.get("id"))
                            # Ensure the Row has all columns defined in your DDL
                            response_rows.append(
                                Row(
                                    survey_id=str(sid),
                                    response_id=rid,
                                    status=r.get("status"),
                                    is_test=str(r.get("is_test")),
                                    date_started=r.get("date_started"),
                                    date_submitted=r.get("date_submitted"),
                                    load_ts=upd_ts,
                                )
                            )
                            for qid, qval in (r.get("survey_data") or {}).items():
                                val = qval.get("answer")
                                if val is not None:
                                    detail_rows.append(
                                        Row(
                                            survey_id=str(sid),
                                            response_id=rid,
                                            question_id=str(qid),
                                            question_type=q_type,
                                            value=str(val),
                                            load_ts=upd_ts,
                                        )
                                    )

        # Return Logic with Schema
        # ddl_schema = getattr(self.config, "schemas", {}).get(self.entity)
        # data_map = {"survey": survey_rows, "question": question_rows, "response": response_rows, "response_detail": detail_rows}
        # df = self.spark.createDataFrame(data_map[self.entity], schema=ddl_schema)
        # return df

        # 1. Retrieve the schema mapping from your flattened config
        all_schemas = getattr(self.config, "schemas", {})

        # Get the specific DDL string for the current entity
        ddl_schema = all_schemas.get(self.entity.lower().strip())
        # :star: RETURN BASED ON ENTITY
        # RETURN BASED ON ENTITY
        if self.entity == "survey":
            # raise Exception("self.entity:, ddl_schema"+self.entity+", "+str(ddl_schema))
            batch_df = self.spark.createDataFrame(survey_rows, schema=ddl_schema)

            # --- DEBUG BLOCK ---
            # print(f"DEBUG: Successfully fetched {df.count()} rows")
            batch_df.show(5)
            # -------------------

            return self._convert_batch_to_streaming(batch_df, ddl_schema)

        if self.entity == "question":
            # Handle the None case safely
            if ddl_schema is None:
                logger.error(
                    f"SCHEMA MISSING: '{self.entity}' not found in config schemas: {all_schemas}"
                )
                # Use a hardcoded fallback to prevent a crash if needed
                ddl_schema = "survey_id STRING, question_id STRING, question_type STRING, value STRING, load_ts TIMESTAMP"
            if not question_rows:
                logger.warning(
                    f"No data found for entity '{self.entity}'. Creating an empty DataFrame."
                )
                # Return an empty DataFrame with the correct structure

            batch_df = self.spark.createDataFrame(question_rows, schema=ddl_schema)

            # --- DEBUG BLOCK ---
            # print(f"DEBUG: Successfully fetched {df.count()} rows")
            batch_df.show(5)
            # -------------------

            return self._convert_batch_to_streaming(batch_df, ddl_schema)

        if self.entity == "response":
            if ddl_schema is None:
                logger.error(
                    f"SCHEMA MISSING: '{self.entity}' not found in config schemas: {all_schemas}"
                )
                # Use a hardcoded fallback to prevent a crash if needed
                ddl_schema = "survey_id STRING, response_id STRING, status STRING, is_test STRING, date_started STRING, date_submitted STRING, load_ts TIMESTAMP"

            if not response_rows:
                logger.warning(
                    f"No data found for entity '{self.entity}'. Creating an empty DataFrame."
                )
                # Return an empty DataFrame with the correct structure
                return self.spark.createDataFrame([], schema=ddl_schema)
            batch_df = self.spark.createDataFrame(response_rows, schema=ddl_schema)
            # print(f"DEBUG: Successfully fetched {df.count()} rows")
            batch_df.show(5)
            return self._convert_batch_to_streaming(batch_df, ddl_schema)

        if self.entity == "response_detail":
            if ddl_schema is None:
                logger.error(
                    f"SCHEMA MISSING: '{self.entity}' not found in config schemas: {all_schemas}"
                )
                # Use a hardcoded fallback to prevent a crash if needed
                ddl_schema = "survey_id STRING, response_id STRING, question_id STRING, question_type STRING, value STRING, load_ts TIMESTAMP"

            if not detail_rows:
                logger.warning(
                    f"No data found for entity '{self.entity}'. Creating an empty DataFrame."
                )
                # Return an empty DataFrame with the correct structure
                return self.spark.createDataFrame([], schema=ddl_schema)
            batch_df = self.spark.createDataFrame(detail_rows, schema=ddl_schema)
            # print(f"DEBUG: Successfully fetched {df.count()} rows")
            batch_df.show(5)
            return self._convert_batch_to_streaming(batch_df, ddl_schema)

        raise ValueError("Unknown entity")
