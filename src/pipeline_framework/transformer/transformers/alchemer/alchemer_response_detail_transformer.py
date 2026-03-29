"""
Alchemer response_detail transformer - explodes response JSON survey_data map into bronze schema
"""

import pyspark.sql.functions as F
from config.pipeline_config import PipelineConfig
from pyspark.sql import DataFrame
from pyspark.sql.types import MapType, StringType, StructField, StructType
from transformer.base_transformer import BaseTransformer


class AlchemerResponseDetailTransformer(BaseTransformer):
    """
    Derives response_detail rows from the same Alchemer response JSON.

    Each response item contains a `survey_data` map keyed by question_id.
    This transformer double-explodes: first the `data` array, then the
    `survey_data` map, to produce one row per (response, question) pair.
    """

    def __init__(self, config: PipelineConfig = None):
        self.config = config

    def _transform(self, df: DataFrame) -> DataFrame:
        """
        Double-explode data array then survey_data map.

        Input JSON shape:
            {"survey_id": "...", "type": "responses",
             "data": [{"id": "178",
                       "survey_data": {
                           "12": {"answer": "...", "type": "ESSAY", "id": 12},
                           "13": {"answer": "...", "type": "TEXTBOX", "id": 13}}},
                      ...]}

        Output columns: id, survey_id, response_id, question_id,
                        question_type, value, upd_ts
        """
        # Step 1: explode the responses array
        responses = df.select(
            F.col("survey_id"),
            F.explode(F.col("data")).alias("response"),
        )

        # Step 2: convert survey_data STRUCT to MAP (Spark infers numeric-key JSON objects
        # as STRUCT, not MAP; to_json + from_json forces the correct MapType)
        survey_data_map_schema = MapType(
            StringType(),
            StructType(
                [
                    StructField("answer", StringType(), True),
                    StructField("type", StringType(), True),
                    StructField("id", StringType(), True),
                ]
            ),
        )
        responses = responses.withColumn(
            "survey_data_map",
            F.from_json(
                F.to_json(F.col("response.survey_data")), survey_data_map_schema
            ),
        )

        # Step 3: explode the survey_data map → key = question_id, value = answer struct
        details = responses.select(
            F.col("survey_id"),
            F.col("response.id").alias("response_id"),
            F.explode(F.col("survey_data_map")),  # produces 'key' and 'value' columns
        )

        # Step 4: project to final schema
        return details.select(
            F.monotonically_increasing_id().cast("int").alias("id"),
            F.col("survey_id"),
            F.col("response_id"),
            F.col("key").alias("question_id"),
            F.col("value.type").alias("question_type"),
            F.col("value.answer").alias("value"),
            F.current_timestamp().alias("upd_ts"),
        )
