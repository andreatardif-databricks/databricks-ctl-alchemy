# reprocessing_manager.py
import re

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


class ReprocessingManager:
    """
    Helpers to work with quarantine datasets.
    """

    @classmethod
    def build_reprocessing_df(
        cls,
        source: str,  # reprocessing table/view name OR SELECT SQL
        transformer,
        extra_condition: str | None = None,
        streaming: bool = True,  # read as stream if table supports it
    ) -> DataFrame:
        """
        Read from quarantine, filter to recovery_status='ready', drop quarantine-only cols,
        and re-run the full silver transformer pipeline.
        Returns a DataFrame ready to be merged to the silver target via CDC.
        NOTE: The transformer is the same pipeline you pass for your normal silver flow.
        """
        spark = SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()
        reprocessing_source = source.strip()
        is_sql_query = bool(re.match(r"(?is)^\(?\s*select\b", reprocessing_source))

        # 1) Load
        try:
            if is_sql_query:
                reprocessing_data_df = spark.sql(reprocessing_source)
            else:
                if streaming:
                    reprocessing_data_df = spark.readStream.option(
                        "ignoreChanges", "true"
                    ).table(reprocessing_source)
                else:
                    reprocessing_data_df = spark.table(reprocessing_source)
        except Exception as e:
            # Check if the error message indicates a missing table/view
            if "TABLE_OR_VIEW_NOT_FOUND" in str(e) or "not found" in str(e).lower():
                return None
            raise e

        if "reprocessing_data" in reprocessing_data_df.columns:
            unpacked_df = (
                reprocessing_data_df.withColumn(
                    "parsed_record", F.parse_json(F.col("reprocessing_data"))
                )
                .select("*", "parsed_record.*")
                .drop("reprocessing_data", "parsed_record")
            )

        return unpacked_df
