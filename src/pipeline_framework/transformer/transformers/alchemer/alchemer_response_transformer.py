"""
Alchemer response transformer - explodes response array JSON into bronze schema
"""

import pyspark.sql.functions as F
from config.pipeline_config import PipelineConfig
from pyspark.sql import DataFrame
from transformer.base_transformer import BaseTransformer


class AlchemerResponseTransformer(BaseTransformer):
    """Explodes Alchemer response JSON (data array) into the response bronze table schema."""

    def __init__(self, config: PipelineConfig = None):
        self.config = config

    def _transform(self, df: DataFrame) -> DataFrame:
        """
        Explode the `data` array and extract response fields.

        Input JSON shape:
            {"survey_id": "...", "type": "responses",
             "data": [{"id": "178", "status": "Complete", "is_test_data": "0",
                       "date_started": "2016-02-26 11:43:06 EST",
                       "date_submitted": "2016-02-26 11:46:16 EST",
                       "survey_data": {...}}, ...]}
        """
        exploded = df.select(
            F.col("survey_id"),
            F.col("_rescued_data"),
            F.explode(F.col("data")).alias("response"),
        )
        return exploded.select(
            F.col("survey_id"),
            F.col("response.id").alias("response_id"),
            F.col("response.status").alias("status"),
            F.col("response.is_test_data").alias("is_test_data"),
            F.to_timestamp(
                F.col("response.date_started"), "yyyy-MM-dd HH:mm:ss z"
            ).alias("datestarted"),
            F.to_timestamp(
                F.col("response.date_submitted"), "yyyy-MM-dd HH:mm:ss z"
            ).alias("datesubmitted"),
            F.current_timestamp().alias("upd_ts"),
            F.col("_rescued_data"),
        )
