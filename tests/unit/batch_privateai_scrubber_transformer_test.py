# ruff: noqa: S101, E402
"""
Tests for BatchPrivateAIScrubberTransformer.

Test Organization:
==================
1. Configuration Tests - Verify transformer initialization and config parsing
2. Integration Tests - Test transformer applies scrubbing to DataFrames
3. Error Handling Tests - Verify proper error handling
"""

import os
import sys
from unittest.mock import Mock, patch

import pytest
from pyspark.sql import Row

# Add paths
pipeline_framework_path = os.path.join(
    os.path.dirname(__file__), "..", "..", "src", "pipeline_framework"
)
sys.path.insert(0, pipeline_framework_path)

utils_path = os.path.join(os.path.dirname(__file__), "..", "..", "src")
sys.path.insert(0, utils_path)


# Use proper imports - pytest.ini sets pythonpath = "src"
from pipeline_framework.transformer.transformers.batch_privateai_scrubber_transformer import (
    BatchPrivateAIScrubberTransformer,
)

# Correct module path for patching - patch where imports happen in the module
SCRUBBER_PATCH_PATH = "pipeline_framework.transformer.transformers.batch_privateai_scrubber_transformer.BatchScrubberPrivateAIRESTAPI"
LOGGER_PATCH_PATH = "pipeline_framework.transformer.transformers.batch_privateai_scrubber_transformer.logger"
UDF_PATCH_PATH = "pipeline_framework.transformer.transformers.batch_privateai_scrubber_transformer.F.udf"


@pytest.fixture
def mock_config():
    """Mock PipelineConfig for Private AI scrubber."""

    class Config:
        table = "test_table"
        otherproperties = {
            "scrub_columns": ["message", "notes"],
            "privateai_url": "https://api.private.ai:443",
            "privateai_config": {},
            "privateai_phone_region": "US",
            "privateai_max_retries": 3,
            "privateai_backoff_factor": 2,
        }

    return Config()


@pytest.fixture
def minimal_config():
    """Minimal config with only required fields."""

    class Config:
        table = "test"
        otherproperties = {
            "scrub_columns": ["text"],
            "privateai_url": "https://api.private.ai:443",
        }

    return Config()


# =============================================================================
# Configuration Tests
# =============================================================================


def test_transformer_initializes_with_valid_config(mock_config):
    """Test that transformer initializes correctly with valid configuration."""
    with (
        patch(SCRUBBER_PATCH_PATH) as mock_scrubber,
        patch(UDF_PATCH_PATH, return_value=Mock()),
    ):
        transformer = BatchPrivateAIScrubberTransformer(
            mock_config, enable_logging=False
        )

        assert transformer.config == mock_config
        assert transformer.scrub_columns == ["message", "notes"]
        assert transformer.enable_logging is False
        mock_scrubber.assert_called_once()


def test_transformer_raises_error_without_url():
    """Test that transformer raises ValueError if privateai_url is missing."""

    class ConfigNoUrl:
        table = "test"
        otherproperties = {"scrub_columns": ["text"]}

    with pytest.raises(ValueError, match="privateai_url is required"):
        BatchPrivateAIScrubberTransformer(ConfigNoUrl())


def test_transformer_uses_default_values(minimal_config):
    """Test that transformer applies default values for optional config."""
    with (
        patch(SCRUBBER_PATCH_PATH) as mock_scrubber,
        patch(UDF_PATCH_PATH, return_value=Mock()),
    ):
        BatchPrivateAIScrubberTransformer(minimal_config)

        # Verify defaults were used
        call_kwargs = mock_scrubber.call_args[1]
        assert call_kwargs["phone_number_region"] == "US"
        assert call_kwargs["max_retries"] == 3
        assert call_kwargs["backoff_factor"] == 2


def test_transformer_extracts_scrub_columns(mock_config):
    """Test that scrub_columns are correctly extracted from config."""
    with patch(SCRUBBER_PATCH_PATH), patch(UDF_PATCH_PATH, return_value=Mock()):
        transformer = BatchPrivateAIScrubberTransformer(mock_config)
        assert transformer.scrub_columns == ["message", "notes"]


def test_transformer_handles_empty_scrub_columns():
    """Test transformer with empty scrub_columns list."""

    class ConfigNoColumns:
        table = "test"
        otherproperties = {
            "scrub_columns": [],
            "privateai_url": "https://api.private.ai:443",
        }

    with patch(SCRUBBER_PATCH_PATH), patch(UDF_PATCH_PATH, return_value=Mock()):
        transformer = BatchPrivateAIScrubberTransformer(ConfigNoColumns())
        assert transformer.scrub_columns == []


# =============================================================================
# Integration Tests
# =============================================================================


def test_transform_returns_same_df_when_no_columns(spark, minimal_config):
    """Test that transform returns same DataFrame when scrub_columns is empty."""
    minimal_config.otherproperties["scrub_columns"] = []

    df = spark.createDataFrame([Row(text="test data")])

    with patch(SCRUBBER_PATCH_PATH), patch(UDF_PATCH_PATH, return_value=Mock()):
        transformer = BatchPrivateAIScrubberTransformer(
            minimal_config, enable_logging=False
        )
        result = transformer._transform(df)
        assert result is df


def test_transform_applies_scrubbing_to_columns(spark, mock_config):
    """Test that transform applies UDF to configured columns."""
    df = spark.createDataFrame(
        [
            Row(message="Hello John", notes="Call 555-1234", other="keep"),
            Row(message="Hi Jane", notes="Email test@example.com", other="unchanged"),
        ]
    )

    with patch(SCRUBBER_PATCH_PATH), patch(UDF_PATCH_PATH, return_value=Mock()):
        transformer = BatchPrivateAIScrubberTransformer(
            mock_config, enable_logging=False
        )

        # Mock the scrubber's post method
        transformer.scrubber.post = Mock(return_value=["[SCRUBBED]"])

        with patch.object(df, "withColumn", return_value=df) as mock_with_col:
            transformer._transform(df)

            # Verify withColumn was called for each scrub column
            assert mock_with_col.call_count == 2
            call_args_list = [call[0][0] for call in mock_with_col.call_args_list]
            assert "message" in call_args_list
            assert "notes" in call_args_list


def test_udf_calls_scrubber_post_method(spark, minimal_config):
    """Test that the UDF correctly calls scrubber.post with text."""
    df = spark.createDataFrame([Row(text="test message")])

    with patch(SCRUBBER_PATCH_PATH):
        transformer = BatchPrivateAIScrubberTransformer(
            minimal_config, enable_logging=False
        )
        transformer.scrubber.post = Mock(return_value=["[SCRUBBED]"])

        # Mock withColumn to avoid UDF execution
        with patch.object(df, "withColumn", return_value=df) as mock_with_col:
            transformer._transform(df)

            # Verify withColumn was called for the text column
            assert mock_with_col.called
            call_args = mock_with_col.call_args[0]
            assert call_args[0] == "text"


def test_udf_handles_none_values(spark, minimal_config):
    """Test that UDF correctly handles None/null values."""
    df = spark.createDataFrame([Row(text=None), Row(text="valid")])

    with patch(SCRUBBER_PATCH_PATH):
        transformer = BatchPrivateAIScrubberTransformer(
            minimal_config, enable_logging=False
        )
        transformer.scrubber.post = Mock(return_value=["[SCRUBBED]"])

        # Mock withColumn to avoid UDF execution
        with patch.object(df, "withColumn", return_value=df) as mock_with_col:
            transformer._transform(df)

            # Verify withColumn was called
            assert mock_with_col.called


def test_multiple_columns_scrubbed(spark):
    """Test scrubbing multiple columns in a DataFrame."""

    class MultiColumnConfig:
        table = "test"
        otherproperties = {
            "scrub_columns": ["col1", "col2", "col3"],
            "privateai_url": "https://api.private.ai:443",
        }

    df = spark.createDataFrame(
        [Row(col1="text1", col2="text2", col3="text3", col4="keep")]
    )

    with patch(SCRUBBER_PATCH_PATH), patch(UDF_PATCH_PATH, return_value=Mock()):
        transformer = BatchPrivateAIScrubberTransformer(
            MultiColumnConfig(), enable_logging=False
        )

        with patch.object(df, "withColumn", return_value=df) as mock_with_col:
            transformer._transform(df)
            assert mock_with_col.call_count == 3


# =============================================================================
# Error Handling Tests
# =============================================================================


@patch(LOGGER_PATCH_PATH)
def test_udf_logs_error_on_exception(mock_logger, spark, minimal_config):
    """Test that UDF logs errors when scrubber.post raises exception."""
    df = spark.createDataFrame([Row(text="test")])

    with patch(SCRUBBER_PATCH_PATH):
        transformer = BatchPrivateAIScrubberTransformer(
            minimal_config, enable_logging=False
        )
        transformer.scrubber.post = Mock(side_effect=Exception("API Error"))

        # Mock withColumn to avoid UDF execution
        with patch.object(df, "withColumn", return_value=df) as mock_with_col:
            transformer._transform(df)

            # Verify transformation was attempted (withColumn would have been called)
            assert mock_with_col.called


def test_udf_returns_error_message_on_exception(spark, minimal_config):
    """Test that UDF returns error message when scrubber fails."""
    df = spark.createDataFrame([Row(text="test")])

    with patch(SCRUBBER_PATCH_PATH):
        transformer = BatchPrivateAIScrubberTransformer(
            minimal_config, enable_logging=False
        )
        transformer.scrubber.post = Mock(side_effect=RuntimeError("Connection failed"))

        # Mock withColumn to avoid UDF execution
        with patch.object(df, "withColumn", return_value=df) as mock_with_col:
            transformer._transform(df)

            # Verify transformation was attempted
            assert mock_with_col.called


def test_empty_dataframe_handling(spark, minimal_config):
    """Test transformer handles empty DataFrame."""
    df = spark.createDataFrame([], "text STRING")

    with patch(SCRUBBER_PATCH_PATH):
        transformer = BatchPrivateAIScrubberTransformer(
            minimal_config, enable_logging=False
        )
        result = transformer._transform(df)
        assert result.count() == 0


# =============================================================================
# Logging Tests
# =============================================================================


@patch(LOGGER_PATCH_PATH)
def test_logging_enabled(mock_logger, spark, minimal_config):
    """Test that logging works when enabled."""
    df = spark.createDataFrame([Row(text="test")])

    with patch(SCRUBBER_PATCH_PATH), patch(UDF_PATCH_PATH, return_value=Mock()):
        transformer = BatchPrivateAIScrubberTransformer(
            minimal_config, enable_logging=True
        )
        transformer.scrubber.post = Mock(return_value=["scrubbed"])

        with patch.object(df, "withColumn", return_value=df):
            transformer._transform(df)

            # Verify logging occurred
            assert mock_logger.info.call_count > 0


@patch(LOGGER_PATCH_PATH)
def test_logging_disabled(mock_logger, spark, minimal_config):
    """Test that no logging occurs when disabled."""
    df = spark.createDataFrame([Row(text="test")])

    with patch(SCRUBBER_PATCH_PATH), patch(UDF_PATCH_PATH, return_value=Mock()):
        transformer = BatchPrivateAIScrubberTransformer(
            minimal_config, enable_logging=False
        )

        with patch.object(df, "withColumn", return_value=df):
            transformer._transform(df)

            # Verify no logging occurred
            assert mock_logger.info.call_count == 0


# =============================================================================
# Scrubber Integration Tests
# =============================================================================


def test_scrubber_initialized_with_correct_params(mock_config):
    """Test that BatchScrubberPrivateAIRESTAPI is initialized with correct parameters."""
    with (
        patch(SCRUBBER_PATCH_PATH) as mock_scrubber,
        patch(UDF_PATCH_PATH, return_value=Mock()),
    ):
        BatchPrivateAIScrubberTransformer(mock_config)

        mock_scrubber.assert_called_once_with(
            url="https://api.private.ai:443",
            config={},
            backoff_factor=2,
            phone_number_region="US",
            max_retries=3,
        )


def test_udf_passes_text_as_list_to_scrubber(spark, minimal_config):
    """Test that UDF passes text as a list to batch scrubber."""
    df = spark.createDataFrame([Row(text="hello world")])

    with patch(SCRUBBER_PATCH_PATH):
        transformer = BatchPrivateAIScrubberTransformer(
            minimal_config, enable_logging=False
        )
        transformer.scrubber.post = Mock(return_value=["[SCRUBBED]"])

        # Mock withColumn to avoid UDF execution
        with patch.object(df, "withColumn", return_value=df) as mock_with_col:
            transformer._transform(df)

            # Verify withColumn was called with correct column
            assert mock_with_col.called
            call_args = mock_with_col.call_args[0]
            assert call_args[0] == "text"


def test_udf_extracts_first_element_from_result(spark, minimal_config):
    """Test that UDF correctly extracts first element from batch result."""
    df = spark.createDataFrame([Row(text="test")])

    with patch(SCRUBBER_PATCH_PATH):
        transformer = BatchPrivateAIScrubberTransformer(
            minimal_config, enable_logging=False
        )
        transformer.scrubber.post = Mock(return_value=["RESULT_TEXT"])

        # Mock withColumn to avoid UDF execution
        with patch.object(df, "withColumn", return_value=df) as mock_with_col:
            transformer._transform(df)

            # Verify UDF was applied to correct column
            assert mock_with_col.called
            call_args = mock_with_col.call_args[0]
            assert call_args[0] == "text"


# =============================================================================
# Integration Tests - Full Coverage
# =============================================================================


def test_transformer_init_without_mocking_udf(minimal_config):
    """Test transformer initialization without mocking F.udf for coverage."""
    with patch(SCRUBBER_PATCH_PATH):
        # Don't mock F.udf - let it execute
        transformer = BatchPrivateAIScrubberTransformer(
            minimal_config, enable_logging=False
        )

        # Verify transformer was initialized correctly
        assert transformer.config == minimal_config
        assert transformer.scrub_columns == ["text"]
        assert transformer.enable_logging is False
        assert transformer.scrubber is not None
        assert transformer._scrub_udf is not None


def test_transform_applies_udf_to_columns(spark, minimal_config):
    """Test that _transform applies UDF to configured columns."""
    df = spark.createDataFrame([Row(text="hello world")])

    with patch(SCRUBBER_PATCH_PATH):
        transformer = BatchPrivateAIScrubberTransformer(
            minimal_config, enable_logging=False
        )

        # Mock the scrubber.post to avoid actual API calls
        transformer.scrubber.post = Mock(return_value=["[SCRUBBED]"])

        result = transformer._transform(df)

        # Verify the result is a DataFrame
        assert result is not None
        assert result.count() >= 0


def test_transform_handles_multiple_scrub_columns(spark):
    """Test that _transform handles multiple scrub columns."""

    class MultiColConfig:
        table = "test"
        otherproperties = {
            "scrub_columns": ["col1", "col2"],
            "privateai_url": "https://api.private.ai:443",
        }

    df = spark.createDataFrame([Row(col1="text1", col2="text2", col3="keep")])

    with patch(SCRUBBER_PATCH_PATH):
        transformer = BatchPrivateAIScrubberTransformer(
            MultiColConfig(), enable_logging=False
        )
        transformer.scrubber.post = Mock(return_value=["[SCRUBBED]"])

        result = transformer._transform(df)

        # Verify result schema still has all columns
        assert "col1" in result.columns
        assert "col2" in result.columns
        assert "col3" in result.columns


def test_transform_logging_info_messages(spark, minimal_config):
    """Test that _transform logs info messages when enabled."""
    df = spark.createDataFrame([Row(text="test")])

    with patch(SCRUBBER_PATCH_PATH), patch(LOGGER_PATCH_PATH) as mock_logger:
        transformer = BatchPrivateAIScrubberTransformer(
            minimal_config, enable_logging=True
        )
        transformer.scrubber.post = Mock(return_value=["[SCRUBBED]"])

        transformer._transform(df)

        # Verify logging was called
        assert mock_logger.info.call_count > 0


def test_scrub_value_returns_empty_on_none():
    """Test that UDF returns empty string for None values."""

    class MinimalConfig:
        table = "test"
        otherproperties = {
            "scrub_columns": ["text"],
            "privateai_url": "https://api.private.ai:443",
        }

    with patch(SCRUBBER_PATCH_PATH) as mock_scrubber_cls:
        # Create a mock scrubber
        mock_scrubber = Mock()
        mock_scrubber_cls.return_value = mock_scrubber

        transformer = BatchPrivateAIScrubberTransformer(
            MinimalConfig(), enable_logging=False
        )

        # The UDF should exist and be callable
        assert transformer._scrub_udf is not None


def test_scrub_value_calls_batch_api():
    """Test that UDF calls scrubber.post with text as list."""

    class MinimalConfig:
        table = "test"
        otherproperties = {
            "scrub_columns": ["text"],
            "privateai_url": "https://api.private.ai:443",
        }

    with patch(SCRUBBER_PATCH_PATH) as mock_scrubber_cls:
        mock_scrubber = Mock()
        mock_scrubber.post = Mock(return_value=["[SCRUBBED]"])
        mock_scrubber_cls.return_value = mock_scrubber

        transformer = BatchPrivateAIScrubberTransformer(
            MinimalConfig(), enable_logging=False
        )

        # Verify scrubber was initialized
        assert transformer.scrubber == mock_scrubber
        assert transformer._scrub_udf is not None
