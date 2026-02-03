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
        Read from quarantine, filter to status='ready', drop quarantine-only cols,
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
                    df = spark.readStream.table(src)
                except Exception:
                    df = spark.table(src)  # fallback batch
            else:
                df = spark.table(src)

        # 2) Filter to ready (+ optional extra condition)
        predicate = "status = 'ready'"
        if extra_condition and extra_condition.strip():
            predicate = f"({predicate}) AND ({extra_condition})"
        df = df.filter(predicate)

        # 3) Drop quarantine-only columns if present
        drop_cols = [c for c in ("status") if c in df.columns]
        if drop_cols:
            df = df.drop(*drop_cols)

        # 4) Re-apply the full silver transformation pipeline
        if transformer:
            # This matches your existing usage pattern elsewhere
            df = transformer.transform()(df)
        df = df.drop("error_details") if "error_details" in df.columns else df

        return df
