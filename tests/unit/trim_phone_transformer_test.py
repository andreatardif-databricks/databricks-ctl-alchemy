# ruff: noqa: S101, E402
import os
import sys

import pyspark.sql.functions as F
import pytest
from chispa.dataframe_comparer import assert_df_equality
from pyspark.sql import SparkSession
from pyspark.sql.types import StringType, StructField, StructType

# Make pipeline_framework importable
pipeline_framework_path = os.path.join(
    os.path.dirname(__file__), "..", "..", "src", "pipeline_framework"
)
sys.path.insert(0, pipeline_framework_path)

from config.pipeline_config import PipelineConfig
from transformer.transformers.trim_phone_transformer import TrimPhoneTransformer


@pytest.fixture
def sample_config():
    return PipelineConfig(
        table="test_table",
        catalog="test_catalog",
        schema="test_schema",
        reader="json",
        loader="append",
    )


# # ------------------------------------------------------------------------------
# # Base cases and DEFAULT mode
# # ------------------------------------------------------------------------------


def test_no_trim_rules_configured(spark: SparkSession, sample_config: PipelineConfig):
    """When no trim rules configured, DataFrame should be unchanged"""
    data = [
        ("1234567890",),
        ("9876543210",),
        (None,),
    ]
    df = spark.createDataFrame(data, ["phone"])

    sample_config.phone_trim_config = {}
    transformer = TrimPhoneTransformer(sample_config, enable_logging=False)

    result_df = transformer._transform(df)

    assert_df_equality(result_df, df)


def test_default_mode_behavior(spark: SparkSession, sample_config: PipelineConfig):
    """Verify DEFAULT mode trimming behavior for various phone values"""
    data = [
        ("1234567890",),  # length 10 -> last 6: 567890
        ("001234567890",),  # length 12 -> last 6: 567890
        ("0012345678901",),  # length 13 -> last 6: 678901
        ("123456789",),  # length 9  -> NA
        ("",),  # empty     -> NA
        (None,),  # None      -> NA
        ("12345678901234",),  # length 14 -> NA
    ]
    df = spark.createDataFrame(data, ["phone"])

    sample_config.phone_trim_config = {"columns": [{"column": "phone", "mode": "mask"}]}
    transformer = TrimPhoneTransformer(sample_config, enable_logging=False)

    result_df = transformer._transform(df)

    expected = [
        "567890",
        "567890",
        "678901",
        "NA",
        "NA",
        "NA",
        "NA",
    ]
    expected_df = spark.createDataFrame(expected, ["phone"])
    assert_df_equality(result_df, expected_df)


def test_multiple_columns_mixed_modes(
    spark: SparkSession, sample_config: PipelineConfig
):
    """Transformer should apply different modes per configured column."""
    data = [
        (
            "1234567890",
            "+1-202-555-0147",
        ),  # default -> masked; force -> location (non-None)
    ]
    df = spark.createDataFrame(data, ["phone1", "phone2"])

    sample_config.phone_trim_config = {
        "columns": [
            {"column": "phone1", "mode": "mask"},
            {"column": "phone2", "mode": "geocode", "region": "US", "locale": "en"},
        ]
    }

    transformer = TrimPhoneTransformer(sample_config, enable_logging=False)

    result_df = transformer._transform(df)
    # # DEFAULT returns last 6 digits
    # assert [row.phone1 for row in result] == ["567890"]

    # # FORCE returns a location name (string) if phonenumbers is available; else None
    # val = result[0].phone2
    # assert (val is None) or (isinstance(val, str) and len(val) > 0)

    expected_df_phone1 = spark.createDataFrame([("567890",)], ["phone1"])

    assert "phone1" in result_df.columns
    assert dict(result_df.dtypes)["phone1"] in ("string",)

    result_phone1_df = result_df.select("phone1")
    assert expected_df_phone1.exceptAll(result_phone1_df).count() == 0
    assert result_phone1_df.exceptAll(expected_df_phone1).count() == 0

    # --- Assert for phone2: geocode output is either None or a non-empty string ---
    assert "phone2" in result_df.columns
    assert dict(result_df.dtypes)["phone2"] in ("string",)

    valid_geocode_rows = result_df.where(
        F.col("phone2").isNull() | (F.length(F.col("phone2")) > 0)
    )
    assert valid_geocode_rows.count() == result_df.count()


# ------------------------------------------------------------------------------
# FORCE mode (requires phonenumbers); tests skip if library missing
# ------------------------------------------------------------------------------


def test_force_mode_valid_us_numbers(
    spark: SparkSession, sample_config: PipelineConfig
):
    """Valid US phone numbers should return location name in FORCE mode"""
    data = [
        ("2025551234",),  # DC area code
        ("2125550000",),  # NYC area code
        ("2136210000",),  # Los Angeles area code
        ("+1-312-222-0000",),  # Chicago with +1
    ]
    df = spark.createDataFrame(data, ["phone"])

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
        ("123456",),  # 6 digits -> too short -> None
        ("12345678901234",),  # 14 digits -> too long -> None
    ]
    df = spark.createDataFrame(data, ["phone"])

    sample_config.phone_trim_config = {
        "columns": [
            {"column": "phone", "mode": "geocode", "region": "US", "locale": "en"}
        ]
    }

    transformer = TrimPhoneTransformer(sample_config, enable_logging=False)

    result = transformer._transform(df)

    schema = StructType([StructField("phone", StringType(), nullable=True)])
    expected_df = spark.createDataFrame([(None,), (None,)], schema=schema)

    assert_df_equality(result, expected_df)


def test_force_mode_special_characters_cleaned(
    spark: SparkSession, sample_config: PipelineConfig
):
    """Phone numbers with special characters should be cleaned and validated in FORCE mode"""
    data = [
        ("(202) 555-1234",),  # parentheses and dashes removed -> valid -> location
        ("202.555.1234",),  # dots removed -> valid -> location
        ("+1 (202) 555-1234",),  # plus and spaces -> valid -> location
    ]
    df = spark.createDataFrame(data, ["phone"])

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
        ("ABC1234567",),  # starts with letters -> regex rejects -> None
        ("1ABC234567",),  # has letters inside -> regex rejects -> None
    ]
    df = spark.createDataFrame(data, ["phone"])

    sample_config.phone_trim_config = {
        "columns": [{"column": "phone", "mode": "geocode"}]
    }
    transformer = TrimPhoneTransformer(sample_config, enable_logging=False)

    result = transformer._transform(df)

    schema = StructType([StructField("phone", StringType(), nullable=True)])
    expected_df = spark.createDataFrame([(None,), (None,)], schema=schema)
    assert_df_equality(result, expected_df)
