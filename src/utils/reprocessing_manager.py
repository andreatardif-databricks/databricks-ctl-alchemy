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
            spark = SparkSession.getActiveSession()

            # Use spark.table(reprocessing_source) to get a batch view of the reprocessing table
            static_reprocessing_data = spark.table(reprocessing_source)

            schema_sample_row = (
                static_reprocessing_data.select("reprocessing_data")
                .filter(F.col("reprocessing_data").isNotNull())
                .first()
            )

            if schema_sample_row:
                raw_json_sample = schema_sample_row["reprocessing_data"]

                # Infer schema from the sample string
                inferred_json_schema = (
                    spark.range(1)
                    .select(F.schema_of_json(F.lit(raw_json_sample)))
                    .collect()[0][0]
                )

                # NOW apply that schema to the original STREAMING 'df'
                unpacked_df = reprocessing_data_df.withColumn(
                    "parsed_record",
                    F.from_json(F.col("reprocessing_data"), inferred_json_schema),
                )

                final_reprocessing_df = unpacked_df.select("*", "parsed_record.*")
                final_reprocessing_df = final_reprocessing_df.drop(
                    "reprocessing_data", "parsed_record"
                )

        return final_reprocessing_df
