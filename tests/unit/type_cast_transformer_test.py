"""
Unit tests for TypeCastTransformer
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

from transformer.transformers.type_cast_transfromer import TypeCastTransformer


def test_type_cast_casts_specified_columns(spark: SparkSession):
    """
    Test that columns are cast to specified types.

    Validates:
    - String → Int
    - String → Timestamp
    - String → Double
    """
    from types import SimpleNamespace

    config = SimpleNamespace(
        type_cast_config={
            "age": "int",
            "enqueue_time": "timestamp",
            "score": "double",
        }
    )
    transformer = TypeCastTransformer(config)

    input_df = spark.createDataFrame(
        [("1", "25", "2024-01-01 10:00:00", "95.5")],
        ["id", "age", "enqueue_time", "score"],
    )

    result = transformer._transform(input_df)

    # Verify types changed
    assert result.schema["age"].dataType.typeName() == "integer", (
        "age should be cast to integer"
    )
    assert result.schema["enqueue_time"].dataType.typeName() == "timestamp", (
        "enqueue_time should be cast to timestamp"
    )
    assert result.schema["score"].dataType.typeName() == "double", (
        "score should be cast to double"
    )

    # Verify values preserved
    row = result.first()
    assert row.age == 25, "age value should be preserved"
    assert row.score == 95.5, "score value should be preserved"


def test_type_cast_invalid_values_become_null(spark: SparkSession):
    """
    Test that invalid casts produce null (don't crash pipeline).

    Critical for data quality: Bad data shouldn't stop processing.

    Validates:
    - "abc" → int produces null
    - "invalid-date" → timestamp produces null
    - Pipeline continues processing
    """
    from types import SimpleNamespace

    config = SimpleNamespace(type_cast_config={"age": "int", "date": "timestamp"})
    transformer = TypeCastTransformer(config)

    input_df = spark.createDataFrame(
        [
            ("1", "25", "2024-01-01"),  # Valid
            ("2", "abc", "invalid-date"),  # Invalid
            ("3", "30", "2024-01-02"),  # Valid
        ],
        ["id", "age", "date"],
    )

    result = transformer._transform(input_df)

    # Should have 3 rows (not crash)
    assert result.count() == 3, "Transformer should process all rows"

    # Row 2 should have nulls
    row2 = result.filter("id = '2'").first()
    assert row2.age is None, "Invalid age should be null"
    assert row2.date is None, "Invalid date should be null"

    # Other rows should be valid
    row1 = result.filter("id = '1'").first()
    assert row1.age == 25, "Valid age should be preserved"


def test_type_cast_skips_missing_columns(spark: SparkSession):
    """
    Test that transformer skips columns not in DataFrame.

    Critical for config portability across tables.

    Validates:
    - No error if config references non-existent column
    - Other columns are still cast correctly
    """
    from types import SimpleNamespace

    config = SimpleNamespace(
        type_cast_config={
            "age": "int",
            "nonexistent_column": "string",  # Not in DF
            "score": "double",
        }
    )
    transformer = TypeCastTransformer(config)

    input_df = spark.createDataFrame([("1", "25", "95.5")], ["id", "age", "score"])

    result = transformer._transform(input_df)

    # Should succeed without error
    assert result.schema["age"].dataType.typeName() == "integer", "age should be cast"
    assert result.schema["score"].dataType.typeName() == "double", (
        "score should be cast"
    )
    # nonexistent_column should not cause error


def test_type_cast_empty_config_returns_unchanged(spark: SparkSession):
    """
    Test that empty config returns DataFrame unchanged.

    Validates:
    - No casting when config is empty
    - No performance overhead
    """
    from types import SimpleNamespace

    config = SimpleNamespace(type_cast_config={})
    transformer = TypeCastTransformer(config)

    input_df = spark.createDataFrame([("1", "25")], ["id", "age"])
    result = transformer._transform(input_df)

    # Schema should be unchanged
    assert result.schema == input_df.schema, "Schema should be unchanged"
    assert result.schema["age"].dataType.simpleString() == "string", (
        "age should remain string"
    )


def test_type_cast_decimal_string_to_int_returns_null(spark: SparkSession):
    """
    Test that decimal strings cast to int return null (not silently truncated).

    With try_cast, "123.99" is not a valid integer literal and returns null.
    This is the safe behavior: no silent precision loss in the pipeline.
    """
    from types import SimpleNamespace

    config = SimpleNamespace(type_cast_config={"value": "int"})
    transformer = TypeCastTransformer(config)

    input_df = spark.createDataFrame(
        [
            ("1", "123.99"),
            ("2", "456.01"),
        ],
        ["id", "value"],
    )

    result = transformer._transform(input_df)

    values = [row.value for row in result.collect()]
    assert values == [None, None], (
        "Decimal strings are not valid int literals and should return null"
    )


def test_type_cast_handles_multiple_date_formats(spark: SparkSession):
    """
    Test that various date formats are handled by Spark's cast.

    Validates:
    - ISO 8601: "2024-01-01T10:00:00"
    - Date only: "2024-01-01"
    - Spark's default casting rules apply
    """
    from types import SimpleNamespace

    config = SimpleNamespace(type_cast_config={"date": "timestamp"})
    transformer = TypeCastTransformer(config)

    input_df = spark.createDataFrame(
        [
            ("1", "2024-01-01T10:00:00"),
            ("2", "2024-01-01"),
            ("3", "2024-01-01 10:00:00"),
        ],
        ["id", "date"],
    )

    result = transformer._transform(input_df)

    # All should cast successfully (Spark is lenient)
    non_null_count = result.filter("date IS NOT NULL").count()
    assert non_null_count == 3, "All date formats should cast successfully"


def test_type_cast_with_none_config(spark: SparkSession):
    """
    Test that transformer handles None config gracefully.

    Validates:
    - No error when config is None
    - Returns DataFrame unchanged
    """
    transformer = TypeCastTransformer(None)

    input_df = spark.createDataFrame([("1", "25")], ["id", "age"])
    result = transformer._transform(input_df)

    assert result.schema == input_df.schema, "Schema should be unchanged"


def test_type_cast_handles_empty_dataframe(spark: SparkSession):
    """
    Test that transformer handles empty DataFrame.

    Validates:
    - No exceptions thrown
    - Schema is updated correctly
    - Result is still empty
    """
    from types import SimpleNamespace

    config = SimpleNamespace(type_cast_config={"age": "int"})
    transformer = TypeCastTransformer(config)

    empty_df = spark.createDataFrame([], "id STRING, age STRING")

    result = transformer._transform(empty_df)

    assert result.count() == 0, "Result should still be empty"
    assert result.schema["age"].dataType.typeName() == "integer", (
        "Type should be cast even on empty DF"
    )


def test_type_cast_preserves_other_columns(spark: SparkSession):
    """
    Test that transformer only casts specified columns.

    Validates:
    - Non-specified columns remain unchanged
    - Only configured columns are cast
    """
    from types import SimpleNamespace

    config = SimpleNamespace(type_cast_config={"age": "int"})
    transformer = TypeCastTransformer(config)

    input_df = spark.createDataFrame(
        [("1", "alice", "25", "engineer")], ["id", "name", "age", "role"]
    )

    result = transformer._transform(input_df)

    # Only age should be cast
    assert result.schema["age"].dataType.typeName() == "integer", "age should be cast"
    assert result.schema["name"].dataType.simpleString() == "string", (
        "name should remain string"
    )
    assert result.schema["role"].dataType.simpleString() == "string", (
        "role should remain string"
    )
