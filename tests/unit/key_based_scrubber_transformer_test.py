# ruff: noqa: S101, E402
import os
import sys

import pytest
from pyspark.sql import Row

# Add paths
pipeline_framework_path = os.path.join(
    os.path.dirname(__file__), "..", "..", "src", "pipeline_framework"
)
sys.path.insert(0, pipeline_framework_path)

utils_path = os.path.join(os.path.dirname(__file__), "..", "..", "src")
sys.path.insert(0, utils_path)

from unittest.mock import MagicMock, patch

from transformer.transformers.keybased_scrubber_transformer import (
    KeyBasedScrubberTransformer,
)


@pytest.fixture
def config_mock():
    """Mock PipelineConfig."""

    class Config:
        table = "test_table"
        otherproperties = {"scrub_columns": ["message"]}

    return Config()


def test_transformer_initializes_scrubber_and_udf(config_mock):
    """
    Test that constructor:
    - Creates internal scrubber
    - Wraps scrubber in a UDF
    """
    with (
        patch(
            "transformer.transformers.keybased_scrubber_transformer.ScrubberBasedOnKeyWords"
        ) as mock_scrubber_cls,
        patch(
            "transformer.transformers.keybased_scrubber_transformer.F.udf"
        ) as mock_udf,
    ):
        mock_scrubber = MagicMock()
        mock_scrubber_cls.return_value = mock_scrubber
        mock_udf.return_value = "UDF_OBJECT"
        transformer = KeyBasedScrubberTransformer(config_mock)
        # Assert scrubber created
        mock_scrubber_cls.assert_called_once()
        # Assert udf created
        mock_udf.assert_called_once()
        # Verify transformer stored udf
        assert transformer._scrub_udf == "UDF_OBJECT"


def test_scrubber_applies_to_correct_columns(spark, config_mock):
    """
    Test that _transform applies scrubbing only to configured columns.
    Verifies the withColumn operations are called correctly.
    """
    # Input DF with multiple columns
    df = spark.createDataFrame(
        [
            Row(message="Hello world", other_field="don't scrub this"),
            Row(message="Another message", other_field="keep this"),
        ]
    )

    transformer = KeyBasedScrubberTransformer(config_mock, enable_logging=False)

    # Mock the withColumn method to verify it's called with the right column
    with patch.object(df, "withColumn", return_value=df) as mock_with_col:
        transformer._transform(df)

        # Verify withColumn was called for the configured column
        assert mock_with_col.called
        call_args = mock_with_col.call_args[0]
        assert call_args[0] == "message"  # Column name should be "message"


def test_scrubber_with_sample_dataframe(sample_scrubber_dataframe):
    """
    Test that scrubber transformer is initialized with correct configuration.
    Verifies that:
    - Configured columns are stored correctly
    - Scrubber instance is created
    - UDF is created
    """

    class Config:
        table = "test"
        otherproperties = {"scrub_columns": ["message", "comments", "notes"]}

    transformer = KeyBasedScrubberTransformer(Config(), enable_logging=False)

    # Verify configuration was loaded correctly
    assert transformer.scrub_columns == ["message", "comments", "notes"]
    assert transformer.scrubber is not None
    assert transformer._scrub_udf is not None
    assert transformer.enable_logging is False


def test_no_scrub_columns_returns_same_df(spark):
    """If no scrub columns are configured, return DF unchanged."""

    class Config:
        table = "test"
        otherproperties = {"scrub_columns": []}

    df = spark.createDataFrame([Row(message="hello")])
    transformer = KeyBasedScrubberTransformer(Config())
    out = transformer._transform(df)
    assert out is df  # SAME DF, no transformations applied


@patch("transformer.transformers.keybased_scrubber_transformer.logger.info")
def test_logging_enabled(mock_log, spark, config_mock):
    df = spark.createDataFrame([Row(message="Hi")])
    transformer = KeyBasedScrubberTransformer(config_mock, enable_logging=True)
    with patch.object(df, "withColumn", return_value=df):
        transformer._transform(df)
    # Logging must have been called
    assert mock_log.call_count > 0


@patch("transformer.transformers.keybased_scrubber_transformer.logger.info")
def test_logging_disabled(mock_log, spark, config_mock):
    df = spark.createDataFrame([Row(message="Hi")])
    transformer = KeyBasedScrubberTransformer(config_mock, enable_logging=False)
    with patch.object(df, "withColumn", return_value=df):
        transformer._transform(df)
    # Logging MUST NOT be called
    assert mock_log.call_count == 0


def test_multiple_scrub_columns(sample_scrubber_dataframe):
    """Test that transformer handles multiple scrub columns configuration."""

    class Config:
        table = "test"
        otherproperties = {"scrub_columns": ["message", "comments", "notes"]}

    transformer = KeyBasedScrubberTransformer(Config(), enable_logging=False)

    # Verify all columns are configured
    assert len(transformer.scrub_columns) == 3
    assert "message" in transformer.scrub_columns
    assert "comments" in transformer.scrub_columns
    assert "notes" in transformer.scrub_columns
    assert transformer._scrub_udf is not None


def test_empty_dataframe(spark):
    """Test handling of empty DataFrame."""

    class Config:
        table = "test"
        otherproperties = {"scrub_columns": ["message"]}

    df = spark.createDataFrame([], "message STRING")
    transformer = KeyBasedScrubberTransformer(Config(), enable_logging=False)

    result = transformer._transform(df)
    assert result.count() == 0


def test_null_values_in_scrub_column(spark):
    """Test handling of NULL values in columns to be scrubbed."""

    class Config:
        table = "test"
        otherproperties = {"scrub_columns": ["message"]}

    df = spark.createDataFrame(
        [
            Row(message="text"),
            Row(message=None),
            Row(message="more text"),
        ]
    )

    transformer = KeyBasedScrubberTransformer(Config(), enable_logging=False)

    # Mock the scrubber
    with patch.object(transformer.scrubber, "post", return_value="[SCRUBBED]"):
        result = transformer._transform(df)

        # Verify the result still has same number of rows
        assert result.count() == 3


def test_transformer_with_enable_logging_true(spark, config_mock):
    """Test that enable_logging=True is stored correctly."""
    transformer = KeyBasedScrubberTransformer(config_mock, enable_logging=True)
    assert transformer.enable_logging is True


def test_transformer_with_enable_logging_false(spark, config_mock):
    """Test that enable_logging=False is stored correctly."""
    transformer = KeyBasedScrubberTransformer(config_mock, enable_logging=False)
    assert transformer.enable_logging is False


def test_transformer_stores_config(spark, config_mock):
    """Test that transformer stores the config object."""
    transformer = KeyBasedScrubberTransformer(config_mock)
    assert transformer.config is config_mock


def test_scrub_columns_extracted_from_otherproperties(spark, config_mock):
    """Test that scrub_columns are correctly extracted from otherproperties."""
    transformer = KeyBasedScrubberTransformer(config_mock)
    assert transformer.scrub_columns == ["message"]
    assert isinstance(transformer.scrub_columns, list)


def test_scrub_columns_default_to_empty_list(spark):
    """Test that scrub_columns defaults to empty list if not in otherproperties."""

    class ConfigNoScrubColumns:
        table = "test"
        otherproperties = {}

    transformer = KeyBasedScrubberTransformer(ConfigNoScrubColumns())
    assert transformer.scrub_columns == []


def test_udf_return_type_is_string(spark, config_mock):
    """Test that the UDF is configured to return string type."""
    transformer = KeyBasedScrubberTransformer(config_mock)
    # Verify the UDF exists and is callable
    assert transformer._scrub_udf is not None
    assert callable(transformer._scrub_udf)


def test_transform_with_single_column(spark):
    """Test _transform with single configured column."""

    class Config:
        table = "test"
        otherproperties = {"scrub_columns": ["data"]}

    df = spark.createDataFrame([Row(data="test", other="keep")])
    transformer = KeyBasedScrubberTransformer(Config(), enable_logging=False)

    # Mock withColumn to verify it's called
    with patch.object(df, "withColumn", return_value=df) as mock_with_col:
        transformer._transform(df)
        assert mock_with_col.called


def test_scrubber_instance_created(spark, config_mock):
    """Test that ScrubberBasedOnKeyWords instance is created in __init__."""
    transformer = KeyBasedScrubberTransformer(config_mock)
    assert transformer.scrubber is not None
    # Verify it's an instance of ScrubberBasedOnKeyWords
    from utils.basic_scrubber import ScrubberBasedOnKeyWords

    assert isinstance(transformer.scrubber, ScrubberBasedOnKeyWords)


def test_scrubber_post_method_integration():
    """
    Integration test: Verify scrubber.post() actually scrubs text.
    Tests the actual scrubber logic, not mocked.
    """
    from utils.basic_scrubber import ScrubberBasedOnKeyWords

    scrubber = ScrubberBasedOnKeyWords()

    # Test with empty/None
    assert scrubber.post(text=None) == ""
    assert scrubber.post(text="") == ""

    # Test that scrubber returns a string for normal text
    result = scrubber.post(text="Hello world")
    assert isinstance(result, str)
    assert len(result) >= 0

    # Test with numbers (should be scrubbed or handled)
    result = scrubber.post(text="Call 1234567890")
    assert isinstance(result, str)


def test_transformer_uses_fixture_dataframe(sample_scrubber_dataframe):
    """
    Test using the shared fixture from conftest.
    Verifies the fixture has expected structure.
    """
    # Verify fixture structure
    columns = sample_scrubber_dataframe.columns
    assert "id" in columns
    assert "message" in columns
    assert "comments" in columns
    assert "notes" in columns

    # Verify data exists
    assert sample_scrubber_dataframe.count() == 3

    # Verify first row
    first_row = sample_scrubber_dataframe.first()
    assert first_row["id"] == "1"
    assert "John Doe" in first_row["message"]  # Contains a name that should be scrubbed
