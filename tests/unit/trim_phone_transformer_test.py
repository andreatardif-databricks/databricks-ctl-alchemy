# ruff: noqa: S101, E402
import os
import sys

import pyspark.sql.functions as F
import pytest
from chispa.dataframe_comparer import assert_df_equality
from pyspark.sql import SparkSession
from pyspark.sql.types import ArrayType, StringType, StructField, StructType

#  Make pipeline_framework importable
pipeline_framework_path = os.path.join(
    os.path.dirname(__file__), "..", "..", "src", "pipeline_framework"
)
sys.path.insert(0, pipeline_framework_path)

from config.pipeline_config import PipelineConfig
from transformer.transformers.trim_phone_transformer import TrimPhoneTransformer


def _get_error_details_schema():
    """Helper function to create error_details array schema"""
    return ArrayType(
        StructType(
            [
                StructField("error_code", StringType(), nullable=True),
                StructField("transformer", StringType(), nullable=True),
                StructField("field", StringType(), nullable=True),
                StructField("error_message", StringType(), nullable=True),
                StructField("exception", StringType(), nullable=True),
                StructField("timestamp", StringType(), nullable=True),
            ]
        )
    )


@pytest.fixture
def sample_config():
    return PipelineConfig(
        table="test_table",
        catalog="test_catalog",
        schema="test_schema",
        reader="streaming_table",
        loader="merge",
    )


# # Base cases and MASK mode


def test_no_trim_rules_configured(spark: SparkSession, sample_config: PipelineConfig):
    """When no trim rules configured, DataFrame should be unchanged"""
    data = [
        ("1234567890", None),
        ("9876543210", None),
        (None, None),
    ]
    schema = StructType(
        [
            StructField("phone", StringType(), nullable=True),
            StructField("error_details", _get_error_details_schema()),
        ]
    )
    df = spark.createDataFrame(data, schema=schema)

    sample_config.phone_trim_config = {}
    transformer = TrimPhoneTransformer(sample_config, enable_logging=False)

    result_df = transformer._transform(df)

    assert_df_equality(result_df, df)


def test_default_mode_behavior(spark: SparkSession, sample_config: PipelineConfig):
    """Verify DEFAULT mode trimming behavior for various phone values"""
    data = [
        ("1234567890", None),  # length 10 -> last 6: 567890
        ("001234567890", None),  # length 12 -> last 6: 567890
        ("0012345678901", None),  # length 13 -> last 6: 678901
        ("123456789", None),  # length 9  -> NA
        ("", None),  # empty     -> NA
        (None, None),  # None      -> NA
        ("12345678901234", None),  # length 14 -> NA
    ]
    schema = StructType(
        [
            StructField("phone", StringType(), nullable=True),
            StructField("error_details", _get_error_details_schema()),
        ]
    )
    df = spark.createDataFrame(data, schema=schema)

    sample_config.phone_trim_config = {"columns": [{"column": "phone", "mode": "mask"}]}
    transformer = TrimPhoneTransformer(sample_config, enable_logging=False)

    result_df = transformer._transform(df)

    expected = [
        ("567890", None),
        ("567890", None),
        ("678901", None),
        ("NA", None),
        ("NA", None),
        ("NA", None),
        ("NA", None),
    ]
    expected_df = spark.createDataFrame(expected, schema=schema)
    assert_df_equality(result_df, expected_df)


def test_multiple_columns_mixed_modes(
    spark: SparkSession, sample_config: PipelineConfig
):
    """Transformer should apply different modes per configured column."""
    data = [
        (
            "1234567890",
            "+1-202-555-0147",
            None,
        ),  # mask -> masked; geocode -> location (non-None)
    ]
    schema = StructType(
        [
            StructField("phone1", StringType(), nullable=True),
            StructField("phone2", StringType(), nullable=True),
            StructField("error_details", _get_error_details_schema()),
        ]
    )
    df = spark.createDataFrame(data, schema=schema)

    sample_config.phone_trim_config = {
        "columns": [
            {"column": "phone1", "mode": "mask"},
            {"column": "phone2", "mode": "geocode", "region": "US", "locale": "en"},
        ]
    }

    transformer = TrimPhoneTransformer(sample_config, enable_logging=False)

    result_df = transformer._transform(df)

    expected_df_phone1 = spark.createDataFrame([("567890",)], ["phone1"])

    assert "phone1" in result_df.columns
    assert dict(result_df.dtypes)["phone1"] in ("string",)

    result_phone1_df = result_df.select("phone1")
    assert expected_df_phone1.exceptAll(result_phone1_df).count() == 0
    assert result_phone1_df.exceptAll(expected_df_phone1).count() == 0

    # geocode output is either None or a non-empty string
    assert "phone2" in result_df.columns
    assert dict(result_df.dtypes)["phone2"] in ("string",)

    valid_geocode_rows = result_df.where(
        F.col("phone2").isNull() | (F.length(F.col("phone2")) > 0)
    )
    assert valid_geocode_rows.count() == result_df.count()


# geocode mode (requires phonenumbers)


def test_force_mode_valid_us_numbers(
    spark: SparkSession, sample_config: PipelineConfig
):
    """Valid US phone numbers should return location name in FORCE mode"""
    data = [
        ("2025551234", None),  # DC area code
        ("2125550000", None),  # NYC area code
        ("2136210000", None),  # Los Angeles area code
        ("+1-312-222-0000", None),  # Chicago with +1
    ]
    schema = StructType(
        [
            StructField("phone", StringType(), nullable=True),
            StructField("error_details", _get_error_details_schema()),
        ]
    )
    df = spark.createDataFrame(data, schema=schema)

    sample_config.phone_trim_config = {
        "columns": [
            {"column": "phone", "mode": "geocode", "region": "US", "locale": "en"}
        ]
    }

    transformer = TrimPhoneTransformer(sample_config, enable_logging=False)

    result = transformer._transform(df)

    assert "phone" in result.columns, "Output column 'phone' missing"
    out_type = dict(result.dtypes)["phone"]
    assert out_type == "string", f"Expected 'string', got '{out_type}'"

    null_count = result.filter(F.col("phone").isNull()).count()
    assert null_count == 0, f"Found {null_count} NULL values in 'phone'"

    empty_count = result.filter(F.length(F.col("phone")) <= 0).count()
    assert empty_count == 0, f"Found {empty_count} empty strings in 'phone'"


def test_force_mode_invalid_lengths(spark: SparkSession, sample_config: PipelineConfig):
    """Phone numbers with invalid lengths should return None in FORCE mode"""
    data = [
        ("123456", None),  # 6 digits -> too short -> None
        ("12345678901234", None),  # 14 digits -> too long -> None
    ]
    schema = StructType(
        [
            StructField("phone", StringType(), nullable=True),
            StructField("error_details", _get_error_details_schema()),
        ]
    )
    df = spark.createDataFrame(data, schema=schema)

    sample_config.phone_trim_config = {
        "columns": [
            {"column": "phone", "mode": "geocode", "region": "US", "locale": "en"}
        ]
    }

    transformer = TrimPhoneTransformer(sample_config, enable_logging=False)

    result = transformer._transform(df)
    expected_df = spark.createDataFrame([(None, None), (None, None)], schema=schema)

    assert_df_equality(result, expected_df)


def test_force_mode_special_characters_cleaned(
    spark: SparkSession, sample_config: PipelineConfig
):
    """Phone numbers with special characters should be cleaned and validated in FORCE mode"""
    data = [
        ("(202) 555-1234", None),  # parentheses and dashes removed -> valid -> location
        ("202.555.1234", None),  # dots removed -> valid -> location
        ("+1 (202) 555-1234", None),  # plus and spaces -> valid -> location
    ]
    schema = StructType(
        [
            StructField("phone", StringType(), nullable=True),
            StructField("error_details", _get_error_details_schema()),
        ]
    )
    df = spark.createDataFrame(data, schema=schema)

    sample_config.phone_trim_config = {
        "columns": [
            {"column": "phone", "mode": "geocode", "region": "US", "locale": "en"}
        ]
    }

    transformer = TrimPhoneTransformer(sample_config, enable_logging=False)

    result = transformer._transform(df)

    assert "phone" in result.columns, "Output column 'phone' missing"
    out_type = dict(result.dtypes)["phone"]
    assert out_type == "string", f"Expected 'string', got '{out_type}'"

    null_count = result.filter(F.col("phone").isNull()).count()
    assert null_count == 0, f"Found {null_count} NULL values in 'phone'"

    empty_count = result.filter(F.length(F.col("phone")) <= 0).count()
    assert empty_count == 0, f"Found {empty_count} empty strings in 'phone'"


def test_force_mode_leading_letters_rejected(
    spark: SparkSession, sample_config: PipelineConfig
):
    """Phone numbers starting with letters should be rejected by regex in FORCE mode"""
    data = [
        ("ABC1234567", None),  # starts with letters -> regex rejects -> None
        ("1ABC234567", None),  # has letters inside -> regex rejects -> None
    ]
    schema = StructType(
        [
            StructField("phone", StringType(), nullable=True),
            StructField("error_details", _get_error_details_schema()),
        ]
    )
    df = spark.createDataFrame(data, schema=schema)

    sample_config.phone_trim_config = {
        "columns": [{"column": "phone", "mode": "geocode"}]
    }
    transformer = TrimPhoneTransformer(sample_config, enable_logging=False)

    result = transformer._transform(df)

    expected_df = spark.createDataFrame([(None, None), (None, None)], schema=schema)
    assert_df_equality(result, expected_df)
