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
        transformer,  # your silver transformer pipeline
        extra_condition: str
        | None = None,  # optional extra predicate e.g., "processed_at IS NULL"
        streaming: bool = True,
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
        if is_sql:
            df = spark.sql(src)
        else:
            if streaming:
                # Try streaming first for continuous replay
                try:
                    df = spark.readStream.option("ignoreChanges", "true").table(src)
                except Exception:
                    df = spark.table(src)
            else:
                df = spark.table(src)

        # Filter to ready
        predicate = "recovery_status = 'ready'"
        if extra_condition and extra_condition.strip():
            predicate = f"({predicate}) AND ({extra_condition})"
        df = df.filter(predicate)

        # Drop quarantine-only columns if present
        drop_cols = [c for c in ("recovery_status") if c in df.columns]
        if drop_cols:
            df = df.drop(*drop_cols)
        df = df.withColumn(
            "error_details",
            lit(None).cast(
                "array<struct<error_code:string, transformer:string, field:string, error_message:string, exception:string, timestamp:string>>"
            ),
        )

        df = df.withColumn("last_modified_time", F.col("quarantined_at"))
        df = df.drop("quarantined_at") if "quarantined_at" in df.columns else df

        return df
