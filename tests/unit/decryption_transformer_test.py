"""
Tests for DecryptionTransformer and underlying decrypt_strategy.

Test Organization:
==================
1. Core Crypto Tests (test_decrypt_*, test_encrypt_*, test_invalid_*)
   - Use REAL cryptographic operations with known test vectors
   - Verify AES-256-CBC encryption/decryption works correctly
   - No mocking - these catch actual crypto bugs

2. Transformer Integration Tests (test_transformer_*)
   - Use mocks for AWS Secrets Manager (can't call real AWS in tests)
   - Verify the transformer wiring and error handling
   - Don't test crypto again - that's covered in Part 1

Why These Tests Matter:
=======================
- Crypto tests ensure we don't break decryption when refactoring
- Known test vectors from Wakanda ensure compatibility
- Transformer tests verify AWS integration without real API calls
"""

# ruff: noqa: S101, S105, E402
import sys
from unittest.mock import MagicMock

mock_dbutils = MagicMock()
sys.modules["databricks.sdk.runtime"] = MagicMock(dbutils=mock_dbutils)
sys.modules["dbruntime"] = MagicMock()
import dataclasses
import logging
import os
import sys
from unittest.mock import MagicMock, Mock, patch

import pytest

# Add paths
pipeline_framework_path = os.path.join(
    os.path.dirname(__file__), "..", "..", "src", "pipeline_framework"
)
sys.path.insert(0, pipeline_framework_path)

utils_path = os.path.join(os.path.dirname(__file__), "..", "..", "src")
sys.path.insert(0, utils_path)

from config.pipeline_config import PipelineConfig
from transformer.transformers.decryption_transformer import DecryptionTransformer

from utils.decrypt_strategy import AES256CBCDecryptStrategy

logger = logging.getLogger(__name__)

# =============================================================================
# Test Constants
# =============================================================================

# Known test key from AES tutorials - NOT A PRODUCTION SECRET
# This key is used in Wakanda's ctl-decryptor tests for compatibility
# Decodes to ASCII: n2r4u7x!A%D*G-KaPdSgVkYp3s6v8y/B
TEST_KEY = "6E327234753778214125442A472D4B6150645367566B59703373367638792F42"


# =============================================================================
# PART 1: Core Crypto Tests (decrypt_strategy.py)
#
# These tests use REAL AES-256-CBC operations with known test vectors.
# They verify the cryptographic implementation is correct.
# =============================================================================


@dataclasses.dataclass(frozen=True)
class CTLPayloadTestCase:
    """Test case for CTL payload decryption"""

    payload: str
    expected: str
    id: str


@pytest.mark.parametrize(
    "test_case",
    [
        # --- Encrypted payloads (with aes256cbc#v0# prefix) ---
        # These verify real decryption works with known ciphertext/plaintext pairs
        CTLPayloadTestCase(
            payload='aes256cbc#v0#{"iv":"t3httVboeXivrN9QJ1qKqQ==","ct":"8hVoYNkerQ1NKxb2pfv1YQ=="}',
            expected="Scrubbed",
            id="encrypted_scrubbed",
        ),
        CTLPayloadTestCase(
            payload='aes256cbc#v0#{"iv":"VB0mx5YNGIKmwMadTylTuQ==","ct":"VvguThS9yC+Ppupr54Uvqw=="}',
            expected="Hello world",
            id="encrypted_hello",
        ),
        # --- Plaintext passthrough ---
        # Data without the prefix should pass through unchanged (for mixed-state data)
        CTLPayloadTestCase(
            payload="plain text without prefix",
            expected="plain text without prefix",
            id="plaintext_passthrough",
        ),
        # --- Edge cases ---
        # Empty/null values should return empty string (not crash)
        CTLPayloadTestCase(payload="", expected="", id="empty_string"),
        CTLPayloadTestCase(payload=None, expected="", id="none_value"),
        # --- Error cases ---
        # Malformed payloads should return descriptive error messages
        CTLPayloadTestCase(
            payload='aes256cbc#v0#{"iv":"x","MISSING_CT":"y"}',
            expected="Exception: wrong json format, expected 'ct' & 'iv' keys",
            id="missing_ct_key",
        ),
        CTLPayloadTestCase(
            payload="aes256cbc#v0#not-valid-json",
            expected="JSONDecodeError: wrong value format",
            id="invalid_json",
        ),
    ],
    ids=lambda tc: tc.id,
)
def test_decrypt_ctl_payload(test_case: CTLPayloadTestCase):
    """
    Test CTL payload decryption with various input types.

    - Verifies the aes256cbc#v0# prefix detection works
    - Ensures encrypted data is correctly decrypted
    - Confirms plaintext passes through unchanged (critical for migrations)
    - Validates graceful handling of malformed data
    """
    aes = AES256CBCDecryptStrategy(encryption_key=TEST_KEY, logger=logger)
    result = aes.decrypt_ctl_payload(encrypted_payload=test_case.payload)
    assert result == test_case.expected


def test_encrypt_decrypt_roundtrip():
    """
    Test that encrypt → decrypt returns the original plaintext.

    - Proves encryption and decryption are inverse operations
    - Tests Unicode handling (Chinese characters, emojis)
    - Verifies empty string handling
    - Catches padding/encoding bugs that would corrupt data
    """
    aes = AES256CBCDecryptStrategy(encryption_key=TEST_KEY)
    iv = "t3httVboeXivrN9QJ1qKqQ=="

    for plaintext in ["Hello, World!", "Unicode: 你好 🌍", ""]:
        encrypted = aes.encrypt_text(iv=iv, text=plaintext)
        decrypted = aes.decrypt_text(iv=iv, encrypted_text=encrypted)
        assert decrypted == plaintext


def test_invalid_encryption_key():
    """
    Test that empty/null encryption keys raise ValueError.

    - Fail-fast prevents silent failures with invalid keys
    - Clear error message helps debugging configuration issues
    - Security: ensures we never encrypt with an empty key
    """
    with pytest.raises(ValueError, match="Encryption key can't be empty"):
        AES256CBCDecryptStrategy(encryption_key="")

    with pytest.raises(ValueError, match="Encryption key can't be empty"):
        AES256CBCDecryptStrategy(encryption_key=None)


# =============================================================================
# PART 2: Transformer Integration Tests (decryption_transformer.py)
#
# These tests verify the transformer integrates correctly with:
# - AWS Secrets Manager (mocked - can't call real AWS in tests)
# - PipelineConfig
#
# We DON'T test actual decryption here - that's covered in Part 1.
# =============================================================================


@pytest.fixture
def mock_config():
    """
    Create a PipelineConfig mock with typical decrypt configuration.

    This simulates what would come from YAML config:
        otherproperties:
          decrypt_columns: [ssn, credit_card]
          encryption_key_secret_arn: arn:aws:secretsmanager:...
          encryption_key_aws_region: us-east-1
    """
    config = Mock(spec=PipelineConfig)
    config.table = "test_table"
    config.otherproperties = {
        "decrypt_columns": ["ssn", "credit_card"],
        "encryption_key_secret_arn": "arn:aws:secretsmanager:us-east-1:123456:secret:key",
        "encryption_key_aws_region": "us-east-1",
        "encryption_key_service_credential": "test-credential",
    }
    config.decrypt_config = {"decrypt_columns": ["ssn", "credit_card"]}
    return config


@patch(
    "transformer.transformers.decryption_transformer.pandas_udf",
    lambda *a, **k: lambda fn: fn,
)
@patch("transformer.transformers.decryption_transformer.get_secret")
def test_transformer_fetches_secret_on_init(mock_get_secret, mock_config):
    """
    Test that transformer fetches encryption key from AWS Secrets Manager on init.

    - Verifies AWS integration is wired correctly
    - Ensures correct ARN and region are passed from config
    - Key is fetched once at init (not per-row) for performance

    Note: Uses @patch to mock AWS Secrets Manager (can't call real AWS in tests).
    """
    mock_get_secret.return_value = TEST_KEY
    from transformer.transformers.decryption_transformer import (
        dbutils as test_mock_dbutils,
    )

    transformer = DecryptionTransformer(config=mock_config)

    # Verify AWS was called with correct arguments from config
    mock_get_secret.assert_called_once_with(
        aws_secret_arn="arn:aws:secretsmanager:us-east-1:123456:secret:key",
        aws_region="us-east-1",
        dbutils=test_mock_dbutils,
        service_credential_name="test-credential",
    )
    assert transformer.config == mock_config


@patch(
    "transformer.transformers.decryption_transformer.pandas_udf",
    lambda *a, **k: lambda fn: fn,
)
@patch("transformer.transformers.decryption_transformer.get_secret")
def test_transformer_secret_failure_raises(mock_get_secret, mock_config):
    """
    Test that secret fetch failure propagates as an exception.

    - Pipeline should fail fast if it can't get the encryption key
    - Error should propagate up (not be silently swallowed)
    - Operators need to know immediately if AWS access is broken

    Note: Uses mock.side_effect to simulate AWS failure.
    """
    mock_get_secret.side_effect = RuntimeError("Unable to fetch key")

    with pytest.raises(RuntimeError):
        DecryptionTransformer(config=mock_config)


@patch(
    "transformer.transformers.decryption_transformer.pandas_udf",
    lambda *a, **k: lambda fn: fn,
)
@patch("transformer.transformers.decryption_transformer.get_secret")
def test_decryption_secret_not_logged(mock_get_secret, mock_config):
    """
    The encryption key must never appear in any log output.
    SECURITY: Secrets surfacing in logs would expose them to monitoring dashboards.
    """
    secret_value = TEST_KEY
    mock_get_secret.return_value = secret_value

    with patch("transformer.transformers.decryption_transformer.logger") as mock_log:  # noqa: F401
        DecryptionTransformer(config=mock_config)
        all_log_calls = str(mock_log.mock_calls)
        assert secret_value not in all_log_calls, (
            "Encryption key must never appear in log output"
        )


@patch(
    "transformer.transformers.decryption_transformer.pandas_udf",
    lambda *a, **k: lambda fn: (lambda col: col),
)
@patch("transformer.transformers.decryption_transformer.get_secret")
def test_aws_key_fetched_exactly_once_across_multiple_transforms(
    mock_get_secret, mock_config, spark
):
    """
    get_secret() must be called exactly once at __init__, not per transform call.
    REGRESSION: Calling AWS per-row is a catastrophic performance regression.
    """
    mock_get_secret.return_value = TEST_KEY

    transformer = DecryptionTransformer(config=mock_config)
    # Simulate multiple micro-batch calls
    df = spark.createDataFrame([("dummy",)], ["col"])
    transformer._transform(df)
    transformer._transform(df)

    assert mock_get_secret.call_count == 1, (
        "AWS Secrets Manager must be called only once (at init), not per transform"
    )


@patch(
    "transformer.transformers.decryption_transformer.pandas_udf",
    lambda *a, **k: lambda fn: (lambda col: col),
)
@patch("transformer.transformers.decryption_transformer.get_secret")
def test_empty_decrypt_columns_returns_df_unchanged(
    mock_get_secret, mock_config, spark
):
    """
    When decrypt_columns is empty, _transform() must return the DataFrame unmodified.
    """
    mock_get_secret.return_value = TEST_KEY
    mock_config.decrypt_config = {"decrypt_columns": []}
    mock_config.otherproperties = {
        "encryption_key_secret_arn": "arn:aws:secretsmanager:us-east-1:123456:secret:key",
        "encryption_key_aws_region": "us-east-1",
        "encryption_key_service_credential": "test-credential",
    }

    transformer = DecryptionTransformer(config=mock_config)
    df = spark.createDataFrame([("hello",)], ["payload"])
    result = transformer._transform(df)

    # Schema and row count must be unchanged
    assert result.schema == df.schema
    assert result.count() == df.count()
    assert result.collect()[0]["payload"] == "hello"
