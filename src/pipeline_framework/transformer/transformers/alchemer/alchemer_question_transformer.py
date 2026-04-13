"""
Alchemer question transformer - explodes question array JSON into bronze schema
"""

import pyspark.sql.functions as F
from config.pipeline_config import PipelineConfig
from pyspark.sql import DataFrame
from transformer.base_transformer import BaseTransformer


class AlchemerQuestionTransformer(BaseTransformer):
    """Explodes Alchemer question JSON (data array) into the question bronze table schema."""

    def __init__(self, config: PipelineConfig = None):
        self.config = config

    def _transform(self, df: DataFrame) -> DataFrame:
        """
        Explode the `data` array and extract question fields.

        Input JSON shape:
            {"survey_id": "...", "type": "questions",
             "data": [{"id": 7, "type": "MULTI_TEXTBOX",
                       "title": {"English": "..."}}, ...]}
        """
        exploded = df.select(
            F.col("survey_id"),
            F.col("_rescued_data"),
            F.explode(F.col("data")).alias("question"),
        )
        return exploded.select(
            F.col("survey_id"),
            F.col("question.id").cast("string").alias("question_id"),
            F.col("question.type").alias("question_type"),
            F.col("question.title.English").alias("value"),
            F.current_timestamp().alias("upd_ts"),
            F.col("_rescued_data"),
        )
