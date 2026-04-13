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
            F.col("_rescued_data"),
            F.explode(F.col("data")).alias("response"),
        )

        # Step 2: convert survey_data to MAP.
        # Spark may infer survey_data as STRUCT (numeric-key objects) or STRING (raw JSON),
        # depending on which files are sampled during schema inference.
        # Normalise to JSON string first, then parse as MapType.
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
        response_fields = {
            f.name: f.dataType for f in responses.schema["response"].dataType.fields
        }
        survey_data_type = response_fields.get("survey_data")
        if isinstance(survey_data_type, StringType):
            # Already a JSON string — parse directly
            json_col = F.col("response.survey_data")
        else:
            # STRUCT or MAP — serialise to JSON string first
            json_col = F.to_json(F.col("response.survey_data"))
        responses = responses.withColumn(
            "survey_data_map",
            F.from_json(json_col, survey_data_map_schema),
        )

        # Step 3: explode the survey_data map → key = question_id, value = answer struct
        details = responses.select(
            F.col("survey_id"),
            F.col("response.id").alias("response_id"),
            F.col("_rescued_data"),
            F.explode(F.col("survey_data_map")),  # produces 'key' and 'value' columns
        )

        # Step 4: project to final schema
        return details.select(
            F.xxhash64(F.col("survey_id"), F.col("response_id"), F.col("key")).alias(
                "id"
            ),
            F.col("survey_id"),
            F.col("response_id"),
            F.col("key").alias("question_id"),
            F.col("value.type").alias("question_type"),
            F.col("value.answer").alias("value"),
            F.current_timestamp().alias("upd_ts"),
            F.col("_rescued_data"),
        )
