# quarantine_manager.py
import re

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import lit


class QuarantineManager:
    """
    Helpers to work with quarantine datasets.
    """

    @classmethod
    def build_ready_replay_df(
        cls,
        source: str,  # quarantine table/view name OR SELECT SQL
        transformer,  # your silver transformer pipeline (same object you pass today)
        extra_condition: str
        | None = None,  # optional extra predicate e.g., "processed_at IS NULL"
        streaming: bool = True,  # read as stream if table supports it
    ) -> DataFrame:
        """
        Read from quarantine, filter to recovery_status='ready', drop quarantine-only cols,
        and re-run the full silver transformer pipeline.

        Returns a DataFrame ready to be merged to the silver target via CDC.

        NOTE: The transformer is the same pipeline you pass for your normal silver flow.
        """
        spark = SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()
        src = source.strip()
        is_sql = bool(re.match(r"(?is)^\(?\s*select\b", src))

        # 1) Load
        try:
            if is_sql:
                df = spark.sql(src)
            else:
                if streaming:
                    # option("ignoreChanges", "true") is useful for Delta streaming
                    # but will fail if the table doesn't exist
                    df = spark.readStream.option("ignoreChanges", "true").table(src)
                else:
                    df = spark.table(src)
        except Exception as e:
            # Check if the error message indicates a missing table/view
            if "TABLE_OR_VIEW_NOT_FOUND" in str(e) or "not found" in str(e).lower():
                return None
            raise e

        # 2) Filter to ready
        predicate = "recovery_status = 'ready'"
        if extra_condition and extra_condition.strip():
            predicate = f"({predicate}) AND ({extra_condition})"
        df = df.filter(predicate)

        # 3) Drop quarantine-only columns if present
        drop_cols = [c for c in ("recovery_status") if c in df.columns]
        if drop_cols:
            df = df.drop(*drop_cols)
        df = df.withColumn(
            "error_details",
            lit(None).cast(
                "array<struct<error_code:string, transformer:string, field:string, error_message:string, exception:string, timestamp:string>>"
            ),
        )
        # # 4) Re-apply the full silver transformation pipeline
        # if transformer:
        #     # This matches your existing usage pattern elsewhere
        #     df = transformer.transform()(df)

        # df = df.withColumn("last_modified_time", F.col("quarantined_at"))
        df = df.drop("quarantined_at") if "quarantined_at" in df.columns else df

        return df

    @classmethod
    def _execute_status_merge(
        cls, source_table: str, batch_df: DataFrame, join_keys: list[str]
    ):
        """
        Internal helper: Performs the actual MERGE on a static (batch) DataFrame.
        """
        # A) Check if batch is empty
        if batch_df.isEmpty():
            return

        spark = SparkSession.getActiveSession()

        # B) Filter for success (error_details is null/empty)
        success_df = (
            batch_df.filter(
                (F.col("error_details").isNull())
                | (F.size(F.col("error_details")) == 0)
            )
            .select(*join_keys)
            .distinct()
        )

        if success_df.isEmpty():
            return

        # C) Run Merge
        temp_view = f"tmp_quarantine_updates_{abs(hash(source_table))}"
        success_df.createOrReplaceTempView(temp_view)

        join_condition = " AND ".join([f"target.{k} = source.{k}" for k in join_keys])

        # Merge back to source to update status
        merge_sql = f"""
            MERGE INTO {source_table} AS target
            USING {temp_view} AS source
            ON {join_condition}
            WHEN MATCHED THEN
              UPDATE SET target.recovery_status = 'completed'
        """
        try:
            spark.sql(merge_sql)
        except Exception as e:
            raise e
        finally:
            spark.catalog.dropTempView(temp_view)

    @classmethod
    def update_source_status(
        cls, source_table: str, processed_df: DataFrame, join_keys: list[str]
    ):
        """
        Updates the source quarantine table.
        Handles both Streaming (via foreachBatch) and Batch DataFrames automatically.
        """
        # CASE 1: STREAMING DATAFRAME
        if processed_df.isStreaming:
            # We define a function to apply to every micro-batch
            def _update_microbatch(batch_df, batch_id):
                cls._execute_status_merge(source_table, batch_df, join_keys)

            # Return the writer. The caller must typically call .start() on this
            # depending on how they chain their writers.
            return processed_df.writeStream.foreachBatch(_update_microbatch)

        # CASE 2: BATCH DATAFRAME
        else:
            cls._execute_status_merge(source_table, processed_df, join_keys)
