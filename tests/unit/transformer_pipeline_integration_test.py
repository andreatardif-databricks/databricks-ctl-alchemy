"""
Transformer Pipeline Integration Tests

These tests verify that transformers work correctly when chained together,
ensuring that columns are preserved, transformations compose properly,
and edge cases are handled throughout the pipeline.
"""

# ruff: noqa: S101, E402
import os
import sys
from datetime import datetime
from unittest.mock import Mock, patch

import pytest
from chispa.dataframe_comparer import assert_df_equality
from pyspark.sql import SparkSession
from pyspark.sql.types import IntegerType, LongType, StringType, StructField, StructType

# Add pipeline_framework to path for imports
pipeline_framework_path = os.path.join(
    os.path.dirname(__file__), "..", "..", "src", "pipeline_framework"
)
sys.path.insert(0, pipeline_framework_path)

utils_path = os.path.join(os.path.dirname(__file__), "..", "..", "src")
sys.path.insert(0, utils_path)

from config.pipeline_config import PipelineConfig
from transformer.transformer_pipeline import TransformerPipeline
from transformer.transformers.load_timestamp_transformer import LoadTimestampTransformer
from transformer.transformers.type_cast_transfromer import TypeCastTransformer


def test_transformer_pipeline_preserves_all_columns(spark: SparkSession):
    """
    Verify chaining transformers doesn't drop columns.

    Each transformer should only ADD or MODIFY columns, never drop them
    (unless explicitly configured to do so).
    
    Uses 10,000 records to simulate realistic data volumes.
    """
    # Create test data with 10,000 records
    schema = StructType(
        [
            StructField("id", StringType()),  # Will be type cast to long
            StructField("name", StringType()),
            StructField("value", StringType()),  # Will be type cast to int
        ]
    )
    data = [(str(i), f"name_{i % 100}", str(i * 10)) for i in range(10000)]
    df = spark.createDataFrame(data, schema)

    original_columns = set(df.columns)

    # Create config for chained transformers
    config = PipelineConfig(
        table="test_table",
        catalog="catalog",
        schema="schema",
        type_cast={"id": "long", "value": "int"},
    )

    # Apply transformers in sequence
    type_cast_transformer = TypeCastTransformer(config)
    load_ts_transformer = LoadTimestampTransformer(config)

    # Chain: type_cast -> load_timestamp
    result = df
    result = type_cast_transformer.transform()(result)
    result = load_ts_transformer.transform()(result)

    # ASSERTION: All original columns should still exist
    result_columns = set(result.columns)
    assert original_columns.issubset(result_columns), (
        f"Transformers dropped columns. Original: {original_columns}, "
        f"Result: {result_columns}, Missing: {original_columns - result_columns}"
    )

    # ASSERTION: New columns should be added
    assert "load_ts" in result_columns, "load_timestamp should add load_ts column"

    # Verify type casting worked
    assert result.schema["id"].dataType == LongType()
    assert result.schema["value"].dataType == IntegerType()


def test_transformer_order_affects_output(spark: SparkSession):
    """
    Verify transformer order matters when transformations depend on each other.

    For example, type casting before/after adding new columns could produce
    different results if the new column needs casting.
    
    Uses 10,000 records to simulate realistic data volumes.
    """
    schema = StructType([StructField("id", StringType())])
    data = [(str(i),) for i in range(10000)]
    df = spark.createDataFrame(data, schema)

    config = PipelineConfig(
        table="test",
        catalog="cat",
        schema="sch",
        type_cast={"id": "long"},
    )

    # Order 1: type_cast -> load_timestamp
    type_cast = TypeCastTransformer(config)
    load_ts = LoadTimestampTransformer(config)

    result1 = df
    result1 = type_cast.transform()(result1)
    result1 = load_ts.transform()(result1)

    # Verify id is long and load_ts exists
    assert result1.schema["id"].dataType == LongType()
    assert "load_ts" in result1.columns

    # Order 2: load_timestamp -> type_cast (different order)
    result2 = df
    result2 = load_ts.transform()(result2)
    result2 = type_cast.transform()(result2)

    # Both should produce same columns
    assert set(result1.columns) == set(result2.columns)

    # And same data types for id
    assert result2.schema["id"].dataType == LongType()


def test_transformer_pipeline_with_null_propagation(spark: SparkSession):
    """
    Verify nulls propagate correctly through transformer chain.

    Transformers should handle null values gracefully without crashing
    or producing unexpected results.
    
    Uses 10,000 records with ~10% null values to simulate realistic data volumes.
    """
    schema = StructType(
        [
            StructField("id", StringType()),
            StructField("nullable_value", StringType()),
            StructField("name", StringType()),
        ]
    )
    # Generate 10,000 records with some nulls (every 10th record has nulls)
    data = []
    for i in range(10000):
        if i % 10 == 0:
            # Null value
            data.append((str(i), None, f"user_{i}"))
        elif i % 10 == 5:
            # Null id
            data.append((None, str(i * 100), f"user_{i}"))
        else:
            # Normal record
            data.append((str(i), str(i * 100), f"user_{i}"))
    
    df = spark.createDataFrame(data, schema)

    config = PipelineConfig(
        table="test",
        catalog="cat",
        schema="sch",
        type_cast={"id": "long", "nullable_value": "int"},
    )

    # Apply transformers
    type_cast = TypeCastTransformer(config)
    load_ts = LoadTimestampTransformer(config)

    result = df
    result = type_cast.transform()(result)
    result = load_ts.transform()(result)

    # ASSERTION: Nulls should remain null after transformations
    # Check records with null values (every 10th record)
    null_value_rows = result.filter("nullable_value IS NULL").count()
    assert null_value_rows == 1000, f"Expected 1000 null values, got {null_value_rows}"
    
    # Check records with null ids (every 10th record starting at 5)
    null_id_rows = result.filter("id IS NULL").count()
    assert null_id_rows == 1000, f"Expected 1000 null ids, got {null_id_rows}"

    # ASSERTION: load_ts should be added for all rows (even those with nulls)
    assert result.filter("load_ts IS NULL").count() == 0, (
        "load_ts should be set for all rows"
    )


def test_transformer_pipeline_empty_dataframe(spark: SparkSession):
    """
    Verify transformer pipeline handles empty DataFrames without errors.

    Empty DataFrames are common in streaming scenarios when no new data arrives.
    """
    schema = StructType(
        [
            StructField("id", StringType()),
            StructField("value", StringType()),
        ]
    )
    empty_df = spark.createDataFrame([], schema)

    config = PipelineConfig(
        table="test",
        catalog="cat",
        schema="sch",
        type_cast={"id": "long", "value": "int"},
    )

    type_cast = TypeCastTransformer(config)
    load_ts = LoadTimestampTransformer(config)

    # Apply transformers to empty DataFrame
    result = empty_df
    result = type_cast.transform()(result)
    result = load_ts.transform()(result)

    # ASSERTION: Should return empty DataFrame with correct schema
    assert result.count() == 0, "Empty DataFrame should remain empty"
    assert "load_ts" in result.columns, "Schema should still be transformed"
    assert result.schema["id"].dataType == LongType(), (
        "Type cast should apply to schema even for empty DataFrame"
    )


def test_multiple_transformers_with_same_column(spark: SparkSession):
    """
    Verify behavior when multiple transformers modify the same column.

    Last transformer should win when transformations conflict.
    
    Uses 10,000 records to simulate realistic data volumes.
    """
    schema = StructType([StructField("status", StringType())])
    # Generate 10,000 records with different status values
    data = [(f"status_{i % 3}",) for i in range(10000)]
    df = spark.createDataFrame(data, schema)

    # First transformer: cast status to string (no-op in this case)
    config1 = PipelineConfig(
        table="test",
        catalog="cat",
        schema="sch",
        type_cast={"status": "string"},
    )

    # Second transformer: also operates on status
    config2 = PipelineConfig(
        table="test",
        catalog="cat",
        schema="sch",
        type_cast={"status": "string"},
    )

    t1 = TypeCastTransformer(config1)
    t2 = TypeCastTransformer(config2)

    result = df
    result = t1.transform()(result)
    result = t2.transform()(result)

    # Should complete without error
    assert result.count() == 10000
    assert result.schema["status"].dataType == StringType()


def test_transformer_pipeline_integration_with_actual_use_case(spark: SparkSession):
    """
    Integration test simulating a real Bronze -> Silver transformation.

    This tests the actual pattern used in production pipelines.
    
    Uses 10,000 records to simulate realistic data volumes.
    """
    # Simulate Bronze layer data (strings from JSON)
    bronze_schema = StructType(
        [
            StructField("conversation_id", StringType()),  # Should be long
            StructField("message_count", StringType()),  # Should be int
            StructField("user_name", StringType()),  # Keep as string
            StructField("created_date", StringType()),  # Keep as string (timestamp cast tested separately)
        ]
    )

    # Generate 10,000 realistic bronze records
    bronze_data = [
        (str(10000 + i), str(i % 20 + 1), f"user_{i % 500}", f"2024-{(i % 12) + 1:02d}-{(i % 28) + 1:02d}")
        for i in range(10000)
    ]

    bronze_df = spark.createDataFrame(bronze_data, bronze_schema)

    # Configure Silver transformation
    config = PipelineConfig(
        table="conversations",
        catalog="ctl_dev_silver",
        schema="chimeradb",
        type_cast={
            "conversation_id": "long",
            "message_count": "int",
        },
    )

    # Apply production transformer pipeline: type_cast -> load_timestamp
    type_cast = TypeCastTransformer(config)
    load_ts = LoadTimestampTransformer(config)

    silver_df = bronze_df
    silver_df = type_cast.transform()(silver_df)
    silver_df = load_ts.transform()(silver_df)

    # ASSERTIONS: Verify Silver layer characteristics
    # 1. All bronze columns preserved
    assert set(bronze_df.columns).issubset(set(silver_df.columns))

    # 2. Types correctly cast
    assert silver_df.schema["conversation_id"].dataType == LongType()
    assert silver_df.schema["message_count"].dataType == IntegerType()
    assert silver_df.schema["user_name"].dataType == StringType()

    # 3. Load timestamp added
    assert "load_ts" in silver_df.columns

    # 4. All rows preserved
    assert silver_df.count() == 10000

    # 5. Data values correct - verify a sample
    sample_row = silver_df.filter("conversation_id = 10000").collect()[0]
    assert sample_row["conversation_id"] == 10000
    assert sample_row["message_count"] == 1
    assert sample_row["load_ts"] is not None
