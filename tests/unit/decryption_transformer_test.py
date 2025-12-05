"""
Test cases for DecryptionTransformer (updated for new constructor)
"""

# ruff: noqa: S101, E402
import os
import sys
from unittest.mock import Mock, patch

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StringType, StructField, StructType

# Add pipeline_framework path
pipeline_framework_path = os.path.join(
    os.path.dirname(__file__), "..", "..", "src", "pipeline_framework"
)
sys.path.insert(0, pipeline_framework_path)

utils_path = os.path.join(os.path.dirname(__file__), "..", "..")
sys.path.insert(0, utils_path)

from config.pipeline_config import PipelineConfig
from transformer.transformers.decryption_transformer import DecryptionTransformer


@pytest.fixture
def mock_config():
    """Create updated PipelineConfig mock"""
    config = Mock(spec=PipelineConfig)
    config.table = "test_table"
    config.otherproperties = {
        "decrypt_columns": ["ssn", "credit_card"],
        "encryption_key_secret_arn": "arn:aws:secretsmanager:us-east-1:123456:secret:key",
        "encryption_key_aws_region": "us-east-1",
    }
    return config


@pytest.fixture
def sample_dataframe(spark: SparkSession):
    schema = StructType(
        [
            StructField("id", StringType(), True),
            StructField("ssn", StringType(), True),
            StructField("credit_card", StringType(), True),
            StructField("name", StringType(), True),
        ]
    )
    data = [
        ("1", "encrypted_ssn_123", "encrypted_cc_456", "John"),
        ("2", "encrypted_ssn_789", "encrypted_cc_012", "Jane"),
        ("3", "encrypted_ssn_345", "encrypted_cc_678", "Bob"),
    ]
    return spark.createDataFrame(data, schema=schema)


# -----------------------------------------------------
# Constructor Tests
# -----------------------------------------------------
@patch(
    "transformer.transformers.decryption_transformer.get_secret_from_aws_secret_manager"
)
@patch("transformer.transformers.decryption_transformer.DecryptionContext")
@patch("transformer.transformers.decryption_transformer.F")
def test_init_success(mock_f, mock_context, mock_get_secret, mock_config):
    mock_get_secret.return_value = (
        "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
    )
    mock_context.return_value = Mock()
    mock_f.udf.return_value = Mock()
    transformer = DecryptionTransformer(config=mock_config)
    assert transformer.config == mock_config
    assert transformer.enable_logging is True
    mock_get_secret.assert_called_once_with(
        "arn:aws:secretsmanager:us-east-1:123456:secret:key", "us-east-1"
    )


@patch(
    "transformer.transformers.decryption_transformer.get_secret_from_aws_secret_manager"
)
@patch("transformer.transformers.decryption_transformer.DecryptionContext")
@patch("transformer.transformers.decryption_transformer.F")
def test_init_logging_disabled(mock_f, mock_context, mock_get_secret, mock_config):
    mock_get_secret.return_value = (
        "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
    )
    mock_context.return_value = Mock()
    transformer = DecryptionTransformer(config=mock_config, enable_logging=False)
    assert transformer.enable_logging is False


@patch(
    "transformer.transformers.decryption_transformer.get_secret_from_aws_secret_manager"
)
def test_init_secret_failure(mock_get_secret, mock_config):
    mock_get_secret.side_effect = RuntimeError("Unable to fetch key")
    with pytest.raises(RuntimeError):
        DecryptionTransformer(config=mock_config)


# -----------------------------------------------------
# Transform Tests
# -----------------------------------------------------
@patch(
    "transformer.transformers.decryption_transformer.get_secret_from_aws_secret_manager"
)
@patch("transformer.transformers.decryption_transformer.DecryptionContext")
@patch("transformer.transformers.decryption_transformer.F")
def test_transform_no_decrypt_columns(
    mock_f, mock_context, mock_get_secret, sample_dataframe
):
    mock_get_secret.return_value = (
        "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
    )
    mock_context.return_value = Mock()
    config = Mock(spec=PipelineConfig)
    config.table = "test_table"
    config.otherproperties = {}  # No decrypt_columns
    transformer = DecryptionTransformer(config=config)
    result_df = transformer._transform(sample_dataframe)
    assert result_df.collect() == sample_dataframe.collect()


@patch(
    "transformer.transformers.decryption_transformer.get_secret_from_aws_secret_manager"
)
@patch("transformer.transformers.decryption_transformer.DecryptionContext")
@patch("transformer.transformers.decryption_transformer.F")
def test_transform_with_empty_list(
    mock_f, mock_context, mock_get_secret, sample_dataframe
):
    mock_get_secret.return_value = (
        "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
    )
    mock_context.return_value = Mock()
    config = Mock(spec=PipelineConfig)
    config.table = "test_table"
    config.otherproperties = {"decrypt_columns": []}
    transformer = DecryptionTransformer(config=config)
    result_df = transformer._transform(sample_dataframe)
    assert result_df.collect() == sample_dataframe.collect()


@patch(
    "transformer.transformers.decryption_transformer.get_secret_from_aws_secret_manager"
)
@patch("transformer.transformers.decryption_transformer.DecryptionContext")
def test_transform_single_column(
    mock_context, mock_get_secret, mock_config, sample_dataframe
):
    mock_get_secret.return_value = (
        "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
    )
    mock_context.return_value = Mock()
    config = Mock(spec=PipelineConfig)
    config.table = "test_table"
    config.otherproperties = {
        "decrypt_columns": ["ssn"],
        "encryption_key_secret_arn": "arn-test",
        "encryption_key_aws_region": "us-east-1",
    }
    transformer = DecryptionTransformer(config=config)
    result_df = transformer._transform(sample_dataframe)
    assert "ssn" in result_df.columns


# -----------------------------------------------------
# Logging Tests
# -----------------------------------------------------
@patch("transformer.transformers.decryption_transformer.logger")
@patch(
    "transformer.transformers.decryption_transformer.get_secret_from_aws_secret_manager"
)
@patch("transformer.transformers.decryption_transformer.DecryptionContext")
def test_logging_enabled(
    mock_context, mock_get_secret, mock_logger, mock_config, sample_dataframe
):
    mock_get_secret.return_value = (
        "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
    )
    mock_context.return_value = Mock()
    transformer = DecryptionTransformer(config=mock_config, enable_logging=True)
    transformer._transform(sample_dataframe)
    assert mock_logger.info.called


@patch("transformer.transformers.decryption_transformer.logger")
@patch(
    "transformer.transformers.decryption_transformer.get_secret_from_aws_secret_manager"
)
@patch("transformer.transformers.decryption_transformer.DecryptionContext")
def test_logging_disabled(mock_context, mock_get_secret, mock_logger, sample_dataframe):
    mock_get_secret.return_value = (
        "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
    )
    mock_context.return_value = Mock()
    config = Mock(spec=PipelineConfig)
    config.table = "table"
    config.otherproperties = {
        "decrypt_columns": ["ssn"],
        "encryption_key_secret_arn": "arn",
        "encryption_key_aws_region": "us-east-1",
    }
    transformer = DecryptionTransformer(config=config, enable_logging=False)
    transformer._transform(sample_dataframe)
    for call in mock_logger.info.call_args_list:
        assert "Decrypting" not in str(call)
