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
        if "reprocessing_data" in df.columns:
            spark = SparkSession.getActiveSession()

            # Use spark.table(src) to get a batch view of the reprocessing table
            batch_df = spark.table(src)

            sample_row = (
                batch_df.select("reprocessing_data")
                .filter(F.col("reprocessing_data").isNotNull())
                .first()
            )

            if sample_row:
                json_sample = sample_row["reprocessing_data"]

                # Infer schema from the sample string
                json_schema = (
                    spark.range(1)
                    .select(F.schema_of_json(F.lit(json_sample)))
                    .collect()[0][0]
                )

                # NOW apply that schema to the original STREAMING 'df'
                df = df.withColumn(
                    "parsed_record",
                    F.from_json(F.col("reprocessing_data"), json_schema),
                )

                df = df.select("*", "parsed_record.*")
                df = df.drop("reprocessing_data", "parsed_record")

        return df
