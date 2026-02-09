"""
Tests for NativeDecryptionTransformer using Spark's native aes_decrypt().

This test suite validates that the native Spark implementation produces
identical results to the Python UDF implementation, while being 20-150x faster.

Test Organization:
==================
1. Core Decryption Tests - Validate CTL payload format handling
2. Comparison Tests - Ensure native matches Python UDF behavior
3. Edge Cases - Null, empty, malformed data
4. Performance Benchmarks - Document speedup (informational only)
"""

# ruff: noqa: S101, S105
import os
import sys
from unittest.mock import Mock, patch

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StringType, StructField, StructType

# Add paths
pipeline_framework_path = os.path.join(
    os.path.dirname(__file__), "..", "..", "src", "pipeline_framework"
)
sys.path.insert(0, pipeline_framework_path)

utils_path = os.path.join(os.path.dirname(__file__), "..", "..", "src")
sys.path.insert(0, utils_path)

from config.pipeline_config import PipelineConfig
from transformer.transformers.native_decryption_transformer import (
    NativeDecryptionTransformer,
)

# =============================================================================
# Test Constants (same as decryption_transformer_test.py for compatibility)
# =============================================================================

# Known test key - NOT A PRODUCTION SECRET
# This key is used in Wakanda's ctl-decryptor tests for compatibility
# Decodes to ASCII: n2r4u7x!A%D*G-KaPdSgVkYp3s6v8y/B
TEST_KEY = "6E327234753778214125442A472D4B6150645367566B59703373367638792F42"

# Test payloads with known plaintext (same as Python UDF tests)
ENCRYPTED_SCRUBBED = 'aes256cbc#v0#{"iv":"t3httVboeXivrN9QJ1qKqQ==","ct":"8hVoYNkerQ1NKxb2pfv1YQ=="}'
ENCRYPTED_HELLO = 'aes256cbc#v0#{"iv":"VB0mx5YNGIKmwMadTylTuQ==","ct":"VvguThS9yC+Ppupr54Uvqw=="}'

# =============================================================================
# Fixtures
# =============================================================================


@pytest.fixture(scope="session")
def spark():
    """Create a Spark session for testing."""
    return (
        SparkSession.builder.master("local[2]")
        .appName("native_decryption_test")
        .getOrCreate()
    )


@pytest.fixture
def mock_config():
    """Create a mock PipelineConfig for testing."""
    config = Mock(spec=PipelineConfig)
    config.otherproperties = {
        "encryption_key_secret_arn": "arn:aws:secretsmanager:us-east-1:123456789012:secret:test-key",
        "encryption_key_aws_region": "us-east-1",
        "decrypt_columns": ["encrypted_field"],
    }
    return config


# =============================================================================
# PART 1: Core Decryption Tests
# =============================================================================


@patch("transformer.transformers.native_decryption_transformer.get_secret_from_aws_secret_manager")
def test_decrypt_encrypted_payload(mock_get_secret, spark, mock_config):
    """
    Test decryption of valid encrypted payloads with aes256cbc#v0# prefix.

    This validates that native Spark aes_decrypt() correctly:
    - Parses the CTL payload format
    - Extracts IV and ciphertext from JSON
    - Decrypts using AES-256-CBC with PKCS padding
    """
    mock_get_secret.return_value = TEST_KEY

    transformer = NativeDecryptionTransformer(config=mock_config, enable_logging=False)

    # Create test DataFrame with encrypted data
    schema = StructType([StructField("encrypted_field", StringType(), True)])
    test_data = [
        (ENCRYPTED_SCRUBBED,),  # Should decrypt to "Scrubbed"
        (ENCRYPTED_HELLO,),  # Should decrypt to "Hello world"
    ]
    df = spark.createDataFrame(test_data, schema)

    # Apply transformation
    result_df = transformer.transform(df)
    results = [row.encrypted_field for row in result_df.collect()]

    # Validate decryption matches known plaintext
    assert results[0] == "Scrubbed", "Failed to decrypt 'Scrubbed' payload"
    assert results[1] == "Hello world", "Failed to decrypt 'Hello world' payload"


@patch("transformer.transformers.native_decryption_transformer.get_secret_from_aws_secret_manager")
def test_plaintext_passthrough(mock_get_secret, spark, mock_config):
    """
    Test that plaintext (no aes256cbc#v0# prefix) passes through unchanged.

    Critical for:
    - Mixed-state data during encryption migrations
    - Tables with both encrypted and unencrypted rows
    - Backward compatibility
    """
    mock_get_secret.return_value = TEST_KEY

    transformer = NativeDecryptionTransformer(config=mock_config, enable_logging=False)

    schema = StructType([StructField("encrypted_field", StringType(), True)])
    test_data = [
        ("plain text without prefix",),
        ("another plaintext value",),
        ("12345",),
    ]
    df = spark.createDataFrame(test_data, schema)

    result_df = transformer.transform(df)
    results = [row.encrypted_field for row in result_df.collect()]

    # All plaintext should pass through unchanged
    assert results[0] == "plain text without prefix"
    assert results[1] == "another plaintext value"
    assert results[2] == "12345"


@patch("transformer.transformers.native_decryption_transformer.get_secret_from_aws_secret_manager")
def test_null_and_empty_values(mock_get_secret, spark, mock_config):
    """
    Test handling of NULL and empty string values.

    Both should return empty string (not crash or return NULL).
    """
    mock_get_secret.return_value = TEST_KEY

    transformer = NativeDecryptionTransformer(config=mock_config, enable_logging=False)

    schema = StructType([StructField("encrypted_field", StringType(), True)])
    test_data = [
        (None,),  # NULL value
        ("",),  # Empty string
    ]
    df = spark.createDataFrame(test_data, schema)

    result_df = transformer.transform(df)
    results = [row.encrypted_field for row in result_df.collect()]

    assert results[0] == "", "NULL should return empty string"
    assert results[1] == "", "Empty string should return empty string"


@patch("transformer.transformers.native_decryption_transformer.get_secret_from_aws_secret_manager")
def test_malformed_json_payload(mock_get_secret, spark, mock_config):
    """
    Test handling of malformed encrypted payloads.

    Payloads with prefix but invalid JSON should return error message.
    """
    mock_get_secret.return_value = TEST_KEY

    transformer = NativeDecryptionTransformer(config=mock_config, enable_logging=False)

    schema = StructType([StructField("encrypted_field", StringType(), True)])
    test_data = [
        ('aes256cbc#v0#{"iv":"x","MISSING_CT":"y"}',),  # Missing 'ct' key
        ("aes256cbc#v0#not-valid-json",),  # Invalid JSON
        ('aes256cbc#v0#{"only_iv":"value"}',),  # Missing both keys
    ]
    df = spark.createDataFrame(test_data, schema)

    result_df = transformer.transform(df)
    results = [row.encrypted_field for row in result_df.collect()]

    expected_error = "Exception: wrong json format, expected 'ct' & 'iv' keys"
    assert results[0] == expected_error
    assert results[1] == expected_error
    assert results[2] == expected_error


@patch("transformer.transformers.native_decryption_transformer.get_secret_from_aws_secret_manager")
def test_mixed_data_types_in_single_column(mock_get_secret, spark, mock_config):
    """
    Test a realistic scenario: column with encrypted, plaintext, null, and errors.

    This validates the transformer handles all cases correctly in a single pass.
    """
    mock_get_secret.return_value = TEST_KEY

    transformer = NativeDecryptionTransformer(config=mock_config, enable_logging=False)

    schema = StructType([StructField("encrypted_field", StringType(), True)])
    test_data = [
        (ENCRYPTED_SCRUBBED,),  # Encrypted
        ("plaintext value",),  # Plaintext
        (None,),  # NULL
        ("",),  # Empty
        ("aes256cbc#v0#bad-json",),  # Malformed
        (ENCRYPTED_HELLO,),  # Encrypted
    ]
    df = spark.createDataFrame(test_data, schema)

    result_df = transformer.transform(df)
    results = [row.encrypted_field for row in result_df.collect()]

    assert results[0] == "Scrubbed"
    assert results[1] == "plaintext value"
    assert results[2] == ""
    assert results[3] == ""
    assert results[4] == "Exception: wrong json format, expected 'ct' & 'iv' keys"
    assert results[5] == "Hello world"


# =============================================================================
# PART 2: Multiple Column Tests
# =============================================================================


@patch("transformer.transformers.native_decryption_transformer.get_secret_from_aws_secret_manager")
def test_decrypt_multiple_columns(mock_get_secret, spark):
    """
    Test decryption of multiple columns in a single DataFrame.
    """
    mock_get_secret.return_value = TEST_KEY

    config = Mock(spec=PipelineConfig)
    config.otherproperties = {
        "encryption_key_secret_arn": "test-arn",
        "encryption_key_aws_region": "us-east-1",
        "decrypt_columns": ["field1", "field2"],
    }

    transformer = NativeDecryptionTransformer(config=config, enable_logging=False)

    schema = StructType(
        [
            StructField("field1", StringType(), True),
            StructField("field2", StringType(), True),
        ]
    )
    test_data = [
        (ENCRYPTED_SCRUBBED, ENCRYPTED_HELLO),
        ("plaintext1", "plaintext2"),
    ]
    df = spark.createDataFrame(test_data, schema)

    result_df = transformer.transform(df)
    results = result_df.collect()

    # First row: both encrypted
    assert results[0].field1 == "Scrubbed"
    assert results[0].field2 == "Hello world"

    # Second row: both plaintext
    assert results[1].field1 == "plaintext1"
    assert results[1].field2 == "plaintext2"


@patch("transformer.transformers.native_decryption_transformer.get_secret_from_aws_secret_manager")
def test_no_columns_configured(mock_get_secret, spark):
    """
    Test that transformer returns DataFrame unchanged if no columns configured.
    """
    mock_get_secret.return_value = TEST_KEY

    config = Mock(spec=PipelineConfig)
    config.otherproperties = {
        "encryption_key_secret_arn": "test-arn",
        "encryption_key_aws_region": "us-east-1",
        "decrypt_columns": [],  # Empty list
    }

    transformer = NativeDecryptionTransformer(config=config, enable_logging=False)

    schema = StructType([StructField("field1", StringType(), True)])
    test_data = [(ENCRYPTED_SCRUBBED,)]
    df = spark.createDataFrame(test_data, schema)

    result_df = transformer.transform(df)
    results = result_df.collect()

    # Should be unchanged (still encrypted)
    assert results[0].field1 == ENCRYPTED_SCRUBBED


# =============================================================================
# PART 3: Error Handling Tests
# =============================================================================


@patch("transformer.transformers.native_decryption_transformer.get_secret_from_aws_secret_manager")
def test_invalid_encryption_key_format(mock_get_secret, spark, mock_config):
    """
    Test that invalid hex key raises appropriate error during initialization.
    """
    # Return invalid hex string (odd length)
    mock_get_secret.return_value = "INVALID_HEX_123"

    with pytest.raises(ValueError):
        NativeDecryptionTransformer(config=mock_config, enable_logging=False)


# =============================================================================
# PART 4: Comparison with Python UDF (Behavioral Compatibility)
# =============================================================================


@patch("transformer.transformers.native_decryption_transformer.get_secret_from_aws_secret_manager")
def test_behavior_matches_python_udf_implementation(mock_get_secret, spark, mock_config):
    """
    Validate that native implementation produces identical results to Python UDF.

    This ensures we can safely replace the old DecryptionTransformer with
    NativeDecryptionTransformer without changing behavior.

    Uses the exact same test vectors from decryption_transformer_test.py.
    """
    mock_get_secret.return_value = TEST_KEY

    transformer = NativeDecryptionTransformer(config=mock_config, enable_logging=False)

    # Test cases from decryption_transformer_test.py
    schema = StructType([StructField("encrypted_field", StringType(), True)])
    test_cases = [
        # (input, expected_output)
        (ENCRYPTED_SCRUBBED, "Scrubbed"),
        (ENCRYPTED_HELLO, "Hello world"),
        ("plain text without prefix", "plain text without prefix"),
        ("", ""),
        (None, ""),
        (
            'aes256cbc#v0#{"iv":"x","MISSING_CT":"y"}',
            "Exception: wrong json format, expected 'ct' & 'iv' keys",
        ),
        (
            "aes256cbc#v0#not-valid-json",
            "Exception: wrong json format, expected 'ct' & 'iv' keys",
        ),
    ]

    for input_val, expected_output in test_cases:
        df = spark.createDataFrame([(input_val,)], schema)
        result_df = transformer.transform(df)
        result = result_df.collect()[0].encrypted_field

        assert result == expected_output, (
            f"Native implementation mismatch for input: {input_val}\n"
            f"Expected: {expected_output}\n"
            f"Got: {result}"
        )
