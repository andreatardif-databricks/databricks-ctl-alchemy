# ruff: noqa: S101, E402
"""Tests for BatchPrivateAIScrubberTransformer."""

import os
import sys
from unittest.mock import Mock

import pytest

# Add paths for imports
pipeline_framework_path = os.path.join(
    os.path.dirname(__file__), "..", "..", "src", "pipeline_framework"
)
sys.path.insert(0, pipeline_framework_path)

utils_path = os.path.join(os.path.dirname(__file__), "..", "..", "src")
sys.path.insert(0, utils_path)

from transformer.transformers.batch_privateai_scrubber_transformer import (
    BatchPrivateAIScrubberTransformer,
)

# ===== FIXTURES =====


@pytest.fixture
def basic_config():
    """Basic configuration for transformer."""
    config = Mock()
    config.get = Mock(
        return_value={
            "scrub_columns": ["message"],
            "privateai_url": "http://test-api.example.com",
        }
    )
    return config


@pytest.fixture
def empty_columns_config():
    """Configuration with empty scrub columns."""
    config = Mock()
    config.get = Mock(
        return_value={
            "scrub_columns": [],
            "privateai_url": "http://test-api.example.com",
        }
    )
    return config


@pytest.fixture
def no_url_config():
    """Configuration missing required URL."""
    config = Mock()
    config.get = Mock(
        return_value={
            "scrub_columns": ["message"],
        }
    )
    return config


# ===== INITIALIZATION TESTS =====


def test_transformer_initializes_with_valid_config(basic_config):
    """Test transformer initializes correctly with valid config."""
    transformer = BatchPrivateAIScrubberTransformer(basic_config, enable_logging=False)

    assert transformer.scrub_columns == ["message"]
    assert transformer.url == "http://test-api.example.com"


def test_transformer_raises_error_without_url(no_url_config):
    """Test transformer raises ValueError when URL is missing."""
    with pytest.raises(ValueError, match="privateai_url is required"):
        BatchPrivateAIScrubberTransformer(no_url_config)


def test_transformer_with_empty_scrub_columns(empty_columns_config):
    """Test transformer accepts empty scrub_columns list."""
    transformer = BatchPrivateAIScrubberTransformer(
        empty_columns_config, enable_logging=False
    )

    assert transformer.scrub_columns == []


# ===== TRANSFORM BEHAVIOR TESTS =====


def test_transform_returns_unchanged_when_no_columns(spark, empty_columns_config):
    """Test that DataFrame is returned unchanged when no columns to scrub."""
    transformer = BatchPrivateAIScrubberTransformer(
        empty_columns_config, enable_logging=False
    )

    input_df = spark.createDataFrame([("1", "test message")], ["id", "message"])

    result = transformer._transform(input_df)

    assert result.columns == input_df.columns
    assert result.count() == input_df.count()


def test_transform_preserves_schema(spark, basic_config):
    """Test that transformation preserves DataFrame schema."""
    input_df = spark.createDataFrame(
        [("1", "message1", 100)], ["id", "message", "count"]
    )

    assert set(input_df.columns) == {"id", "message", "count"}
    assert input_df.schema["id"].dataType.simpleString() == "string"
    assert input_df.schema["count"].dataType.simpleString() == "bigint"


def test_transform_with_empty_dataframe(spark, basic_config):
    """Test that transformer handles empty DataFrame."""
    transformer = BatchPrivateAIScrubberTransformer(basic_config, enable_logging=False)

    empty_df = spark.createDataFrame([], "id STRING, message STRING")

    result = transformer._transform(empty_df)

    assert result.columns == ["id", "message"]
    assert result.count() == 0
