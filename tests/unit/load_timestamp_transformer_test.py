"""
Unit tests for LoadTimestampTransformer
"""

# ruff: noqa: S101, E402
import os
import sys
from datetime import datetime, timedelta

import pytest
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
    assert (
        result.schema["load_ts"].dataType.typeName() == "timestamp"
    ), "load_ts should be TimestampType"

    # Verify no nulls
    null_count = result.filter("load_ts IS NULL").count()
    assert null_count == 0, "load_ts should not have null values"


def test_load_timestamp_is_recent(spark: SparkSession):
    """
    Test that load_ts is a reasonable current timestamp.

    Validates:
    - Timestamp is within last minute (not far past/future)
    - Protects against clock skew bugs
    """
    transformer = LoadTimestampTransformer()
    input_df = spark.createDataFrame([("1",), ("2",)], ["id"])

    result = transformer._transform(input_df)

    # Get the timestamp values
    timestamps = [row.load_ts for row in result.select("load_ts").collect()]
    now = datetime.now()

    # All timestamps should be within 1 minute of now
    for ts_value in timestamps:
        time_diff = abs((ts_value - now).total_seconds())
        assert time_diff < 60, f"Timestamp {ts_value} is not recent (diff: {time_diff}s)"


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
    input_df = (
        spark.createDataFrame([("1",), ("2",)], ["id"])
        .withColumn("load_ts", to_timestamp(lit(old_ts)))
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
    assert (
        result.schema["load_ts"].dataType.typeName() == "timestamp"
    ), "load_ts should be TimestampType"


def test_load_timestamp_with_config(spark: SparkSession):
    """
    Test that transformer accepts config parameter (even if not used).

    Validates:
    - Transformer can be initialized with config
    - Config is stored but doesn't affect behavior
    """
    from types import SimpleNamespace

    config = SimpleNamespace(table="test_table")
    transformer = LoadTimestampTransformer(config)

    input_df = spark.createDataFrame([("1", "alice")], ["id", "name"])
    result = transformer._transform(input_df)

    assert "load_ts" in result.columns
    assert transformer.config == config


def test_load_timestamp_preserves_existing_columns(spark: SparkSession):
    """
    Test that transformer preserves all existing columns.

    Validates:
    - Original columns are not modified
    - load_ts is added as additional column
    """
    transformer = LoadTimestampTransformer()

    input_df = spark.createDataFrame(
        [("1", "alice", 25), ("2", "bob", 30)], ["id", "name", "age"]
    )
    result = transformer._transform(input_df)

    # Verify all original columns present
    assert "id" in result.columns
    assert "name" in result.columns
    assert "age" in result.columns
    assert "load_ts" in result.columns

    # Verify data preserved
    assert result.count() == 2
    first_row = result.filter("id = '1'").first()
    assert first_row.name == "alice"
    assert first_row.age == 25
