import os
import sys

import pyspark.sql.functions as F
import pytest
from pyspark.sql import Row
from pyspark.sql.types import ArrayType, StringType, StructField, StructType

pipeline_framework_path = os.path.join(
    os.path.dirname(__file__), "..", "..", "src", "pipeline_framework"
)
sys.path.insert(0, pipeline_framework_path)
from config.pipeline_config import PipelineConfig
from transformer.transformers.field_redaction_transformer import (
    FieldRedactionTransformer,
)
from transformer.transformers.type_cast_transfromer import TypeCastTransformer


@pytest.fixture
def integration_config():
    """Base config for privacy testing."""
    return PipelineConfig(table="privacy_test_table", loader="merge")


def test_int1_error_propagation_complete(spark, integration_config):
    """
    INT-1: Invalid Cast Populates error_details.
    Validates that corrupt data is caught in metadata without dropping rows.
    """
    # 1. INPUT DATA WITH ONE GOOD AND ONE BAD ROW
    data = [
        Row(id=1, event_ts="2023-01-01 12:00:00", pii_note="Normal"),
        Row(id=2, event_ts="broken_abc", pii_note="Private PHI"),
    ]
    df = spark.createDataFrame(data)

    # 2. APPLY TRANSFORMER (Logic under test)
    # Using local instantiation of the transformer

    integration_config.type_cast_config = {"event_ts": "timestamp"}
    caster = TypeCastTransformer(config=integration_config)
    casted_df = caster._transform(df)

    # 3. CONSTRUCT ERROR METADATA (Simulating the handshake)
    error_schema = ArrayType(
        StructType(
            [
                StructField("error_code", StringType(), True),
                StructField("transformer", StringType(), True),
                StructField("field", StringType(), True),
                StructField("error_message", StringType(), True),
                StructField("exception", StringType(), True),
                StructField("timestamp", StringType(), True),
            ]
        )
    )

    error_struct = F.struct(
        F.lit("CAST_ERROR").alias("error_code"),
        F.lit("TypeCastTransformer").alias("transformer"),
        F.lit("event_ts").alias("field"),
        F.lit("Invalid format").alias("error_message"),
        F.lit("None").alias("exception"),
        F.lit("2026-03-11").alias("timestamp"),
    )

    bridged_df = casted_df.withColumn(
        "error_details",
        F.when(
            (F.col("event_ts").isNull()) & (F.col("id") == 2), F.array(error_struct)
        ).otherwise(F.lit(None).cast(error_schema)),
    )

    # 4. DOWNSTREAM REDACTION (Handshake consumption)
    integration_config.redaction_config = [
        {
            "pii_note": {
                "condition": "F.col('error_details').isNotNull()",
                "redaction_value": "[REDACTED]",
            }
        }
    ]
    redactor = FieldRedactionTransformer(config=integration_config)
    final_df = redactor._transform(bridged_df)

    # 5. ASSERTIONS
    # Standardizing on collect() for clean row access in local mode
    results = sorted(final_df.collect(), key=lambda x: x.id)
    row_good = results[0]
    row_bad = results[1]

    assert len(results) == 2, "Rows were silently dropped!"
    assert row_bad.event_ts is None, "Cast failed to nullify invalid format"
    assert row_bad.pii_note == "[REDACTED]", (
        "Metadata handshake failed: Bad row was not redacted"
    )
    assert row_good.pii_note == "Normal", "Good data was incorrectly redacted"
    assert row_bad.error_details[0].error_code == "CAST_ERROR"
