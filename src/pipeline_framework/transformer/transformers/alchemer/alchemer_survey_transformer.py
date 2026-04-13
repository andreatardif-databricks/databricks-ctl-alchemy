"""
Alchemer survey transformer - flattens survey JSON into bronze schema
"""

import pyspark.sql.functions as F
from config.pipeline_config import PipelineConfig
from pyspark.sql import DataFrame
from transformer.base_transformer import BaseTransformer


class AlchemerSurveyTransformer(BaseTransformer):
    """Flattens Alchemer survey JSON (data dict) into the survey bronze table schema."""

    def __init__(self, config: PipelineConfig = None):
        self.config = config

    def _transform(self, df: DataFrame) -> DataFrame:
        """
        Select and rename fields from the nested `data` struct.

        Input JSON shape:
            {"survey_id": "...", "type": "surveys",
             "data": {"id": "...", "title": "...", "type": "...",
                      "created_on": "...", "modified_on": "...", "status": "...",
                      "statistics": {"Complete": N, "Partial": N, "Deleted": N,
                                     "TestData": "N", "Disqualified": N}}}
        """
        return df.select(
            F.col("data.id").alias("survey_id"),
            F.col("data.title").alias("name"),
            F.col("data.type").alias("type"),
            F.to_timestamp(F.col("data.created_on")).alias("create_on"),
            F.to_timestamp(F.col("data.modified_on")).alias("modified_on"),
            F.col("data.status").alias("status"),
            F.col("data.statistics.Complete").cast("int").alias("stat_complete"),
            F.col("data.statistics.Partial").cast("int").alias("stat_partial"),
            F.col("data.statistics.TestData").cast("int").alias("stat_test"),
            F.col("data.statistics.Deleted").cast("int").alias("stat_delete"),
            F.col("data.statistics.Disqualified").cast("int").alias("stat_disqual"),
            F.current_timestamp().alias("upd_ts"),
            F.col("_rescued_data"),
        )
