# ruff: noqa: S101, E402
import os
import sys
from unittest.mock import MagicMock, patch

import pytest
from pyspark.sql import Row

# Add pipeline_framework to path for imports
pipeline_framework_path = os.path.join(
    os.path.dirname(__file__), "..", "..", "src", "pipeline_framework"
)
sys.path.insert(0, pipeline_framework_path)

utils_path = os.path.join(os.path.dirname(__file__), "..", "..", "src")
sys.path.insert(0, utils_path)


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


@patch("transformer.transformers.keybased_scrubber_transformer.F.col")
@patch("transformer.transformers.keybased_scrubber_transformer.F.udf")
def test_keyword_scrubber_applies_scrubbing(mock_udf, mock_col, spark, config_mock):
    """
    Test that _transform applies keyword-based scrubbing to configured columns.
    """
    # Create fake UDF and fake column
    fake_udf = MagicMock(return_value="SCRUBBED_COL")
    mock_udf.return_value = fake_udf
    mock_col.return_value = "ORIGINAL_COL"
    # Input DF
    df = spark.createDataFrame([Row(message="Hello")])
    transformer = KeyBasedScrubberTransformer(config_mock)
    # Patch DataFrame.withColumn to avoid Spark execution
    with patch.object(df, "withColumn", return_value=df) as mock_withColumn:
        transformer._transform(df)
        # UDF applied to correct column
        mock_withColumn.assert_called_once_with("message", fake_udf("ORIGINAL_COL"))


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
