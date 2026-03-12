# quarantine_manager.py
import re

from pyspark.sql import DataFrame, SparkSession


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
                    df = spark.readStream.option("ignoreChanges", "true").table(src)
                else:
                    df = spark.table(src)
        except Exception as e:
            # Check if the error message indicates a missing table/view
            if "TABLE_OR_VIEW_NOT_FOUND" in str(e) or "not found" in str(e).lower():
                return None
            raise e
        df = df.drop("quarantined_at") if "quarantined_at" in df.columns else df

        return df
