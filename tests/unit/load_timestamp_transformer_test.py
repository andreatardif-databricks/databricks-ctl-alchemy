"""
Unit tests for LoadTimestampTransformer
"""

# ruff: noqa: S101, E402
import os
import sys

from pyspark.sql import SparkSession

# Add pipeline_framework to path for imports
pipeline_framework_path = os.path.join(
    os.path.dirname(__file__), "..", "..", "src", "pipeline_framework"
)
sys.path.insert(0, pipeline_framework_path)

from transformer.transformers.load_timestamp_transformer import (
    LoadTimestampTransformer,
)


def test_load_timestamp_adds_column(spark: SparkSession):
    """
    Test that load_ts column is added to DataFrame.

    Validates:
    - Column is added
    - Column has TimestampType
    - All rows have non-null timestamps
    """
    transformer = LoadTimestampTransformer()

    input_df = spark.createDataFrame([("1", "alice"), ("2", "bob")], ["id", "name"])
    result = transformer._transform(input_df)

    # Verify column added
    assert "load_ts" in result.columns, "load_ts column should be added"

    # Verify type is timestamp
    assert result.schema["load_ts"].dataType.typeName() == "timestamp", (
        "load_ts should be TimestampType"
    )

    # Verify no nulls
    null_count = result.filter("load_ts IS NULL").count()
    assert null_count == 0, "load_ts should not have null values"


def test_load_timestamp_overwrites_existing_column(spark: SparkSession):
    """
    Test behavior when load_ts already exists in DataFrame.

    Expected: Transformer should overwrite with new timestamp.
    This is important for pipeline replay scenarios.
    """
    from pyspark.sql.functions import lit, to_timestamp

    transformer = LoadTimestampTransformer()

    # Create DF with existing old load_ts
    old_ts = "2020-01-01 00:00:00"
    input_df = spark.createDataFrame([("1",), ("2",)], ["id"]).withColumn(
        "load_ts", to_timestamp(lit(old_ts))
    )

    result = transformer._transform(input_df)

    # Verify timestamp was updated (not kept as old value)
    new_timestamps = [row.load_ts for row in result.select("load_ts").collect()]
    for new_ts in new_timestamps:
        assert new_ts.year >= 2024, f"Timestamp should be recent, not {new_ts}"


def test_load_timestamp_handles_empty_dataframe(spark: SparkSession):
    """
    Test that transformer doesn't crash on empty DataFrame.

    Validates:
    - No exceptions thrown
    - Schema includes load_ts column
    - Result is still empty
    """
    transformer = LoadTimestampTransformer()
    empty_df = spark.createDataFrame([], "id STRING, name STRING")

    result = transformer._transform(empty_df)

    assert "load_ts" in result.columns, "load_ts column should be in schema"
    assert result.count() == 0, "Result should still be empty"
    assert result.schema["load_ts"].dataType.typeName() == "timestamp", (
        "load_ts should be TimestampType"
    )
