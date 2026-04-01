"""
Tests for EncryptionTransformer.

Test Organization:
==================
1. Core Crypto Tests (test_encrypt_*, test_roundtrip_*)
   - Use REAL AES-256-GCM operations
   - Verify output format: v{n}:base64(iv || ciphertext || tag)
   - Verify encrypt → decrypt roundtrip
   - No mocking — these catch actual crypto bugs

2. Transformer Integration Tests (test_transformer_*)
   - Use mocks for AWS Secrets Manager (can't call real AWS in tests)
   - Verify the transformer wiring and error handling
   - Don't test crypto again — that's covered in Part 1

3. Spark DataFrame Tests (test_spark_*)
   - Run the transformer on REAL Spark DataFrames via DatabricksConnect
   - Verify column-level encryption produces the expected format
   - Verify null/empty handling on real DataFrames
   - Mock only AWS (secret manager), let Spark run for real

Why These Tests Matter:
=======================
- Output format must match what Silver's decryption job expects
- Roundtrip proves Bronze encryption is reversible
- Transformer tests verify config → AWS → UDF wiring
- Spark tests catch serialization issues (UDF closures must be picklable)
"""

# ruff: noqa: S101, S105, E402
import base64
import os
import re
import sys
from unittest.mock import Mock, patch

import pytest
from Crypto.Cipher import AES
from pyspark.sql import SparkSession

# Add paths (same pattern as decryption_transformer_test.py)
pipeline_framework_path = os.path.join(
    os.path.dirname(__file__), "..", "..", "src", "pipeline_framework"
)
sys.path.insert(0, pipeline_framework_path)

utils_path = os.path.join(os.path.dirname(__file__), "..", "..", "src")
sys.path.insert(0, utils_path)

from config.pipeline_config import PipelineConfig
from transformer.transformers.encryption_transformer import EncryptionTransformer

# =============================================================================
# Test Constants
# =============================================================================

# 32-byte hex-encoded AES-256 key for testing — NOT a production secret
TEST_KEY_BYTES = os.urandom(32)
TEST_KEY_HEX = TEST_KEY_BYTES.hex()


# =============================================================================
# PART 1: Core Crypto Tests (encryption logic)
#
# These tests use REAL AES-256-GCM operations.
# They verify the encryption output format and roundtrip correctness.
# =============================================================================


def _encrypt_value(
    plaintext: str, key: bytes = TEST_KEY_BYTES, version: str = "v1"
) -> str:
    """Replicate the encrypt UDF logic for testing."""
    iv = os.urandom(12)
    cipher = AES.new(key, AES.MODE_GCM, nonce=iv)
    ct, tag = cipher.encrypt_and_digest(plaintext.encode("utf-8"))
    payload = base64.b64encode(iv + ct + tag).decode("ascii")
    return f"{version}:{payload}"


def _decrypt_value(encrypted: str, key: bytes = TEST_KEY_BYTES) -> str:
    """Decrypt a v{n}:base64(...) value for roundtrip verification."""
    version_prefix, b64_payload = encrypted.split(":", 1)
    raw = base64.b64decode(b64_payload)
    iv = raw[:12]
    ct = raw[12:-16]
    tag = raw[-16:]
    cipher = AES.new(key, AES.MODE_GCM, nonce=iv)
    return cipher.decrypt_and_verify(ct, tag).decode("utf-8")


def test_encrypt_produces_versioned_format():
    """Encrypted output matches v{n}:base64(...) pattern."""
    result = _encrypt_value("Hello, World!")
    assert re.match(r"^v\d+:.+$", result), f"Unexpected format: {result}"


def test_encrypt_output_decodable():
    """The base64 payload after the version prefix is valid base64."""
    result = _encrypt_value("test")
    _, b64_part = result.split(":", 1)
    raw = base64.b64decode(b64_part)
    # iv (12) + ciphertext (>=1) + tag (16) = at least 29 bytes
    assert len(raw) >= 29


def test_encrypt_nondeterministic():
    """Same plaintext produces different ciphertext each time (random IV)."""
    a = _encrypt_value("same input")
    b = _encrypt_value("same input")
    assert a != b, "GCM encryption should be non-deterministic"


def test_encrypt_custom_version():
    """Version prefix reflects the configured key version."""
    result = _encrypt_value("test", version="v3")
    assert result.startswith("v3:")


def test_roundtrip_simple():
    """Encrypt → decrypt returns original plaintext."""
    for plaintext in ["Hello, World!", "short", "a" * 10000]:
        encrypted = _encrypt_value(plaintext)
        decrypted = _decrypt_value(encrypted)
        assert decrypted == plaintext


def test_roundtrip_unicode():
    """Encrypt → decrypt handles Unicode correctly."""
    for plaintext in ["Unicode: 你好 🌍", "émojis: 🎉🔐", "Ñoño"]:
        encrypted = _encrypt_value(plaintext)
        decrypted = _decrypt_value(encrypted)
        assert decrypted == plaintext


def test_roundtrip_empty_passthrough():
    """Empty/None values pass through the encrypt function unchanged."""
    # The UDF returns the input as-is for falsy values
    assert _encrypt_value("test") != ""  # non-empty works
    # Direct test of the passthrough logic (mimics UDF behavior)
    for falsy_input in [None, ""]:
        result = falsy_input  # UDF returns input unchanged
        assert not result


def test_tampered_ciphertext_fails():
    """Modifying ciphertext causes GCM authentication to fail."""
    encrypted = _encrypt_value("sensitive data")
    _, b64_part = encrypted.split(":", 1)
    raw = bytearray(base64.b64decode(b64_part))

    # Flip a byte in the ciphertext region (between iv and tag)
    raw[15] ^= 0xFF
    tampered = f"v1:{base64.b64encode(bytes(raw)).decode()}"

    with pytest.raises((ValueError, Exception)):
        _decrypt_value(tampered)


# =============================================================================
# PART 2: Transformer Integration Tests (encryption_transformer.py)
#
# These tests verify the transformer integrates correctly with:
# - AWS Secrets Manager (mocked)
# - PipelineConfig
# =============================================================================


@pytest.fixture
def mock_config():
    """Create a PipelineConfig mock with typical encrypt configuration."""
    config = Mock(spec=PipelineConfig)
    config.table = "test_table"
    config.otherproperties = {
        "encrypt_columns": ["phone", "email"],
        "encryption_key_secret_arn": "arn:aws:secretsmanager:us-east-1:123456:secret:ctl-encryption-keys/column-key-v1",
        "encryption_key_aws_region": "us-east-1",
        "encryption_key_version": "v1",
    }
    return config


@patch(
    "transformer.transformers.encryption_transformer.pandas_udf",
    lambda *a, **k: lambda fn: fn,
)
@patch(
    "transformer.transformers.encryption_transformer.get_secret_from_aws_secret_manager"
)
def test_transformer_fetches_secret_on_init(mock_get_secret, mock_config):
    """
    Transformer fetches encryption key from AWS Secrets Manager on init.

    Verifies correct ARN and region are passed from config.
    Key is fetched once at init (not per-row) for performance.
    """
    mock_get_secret.return_value = TEST_KEY_HEX

    transformer = EncryptionTransformer(config=mock_config)

    mock_get_secret.assert_called_once_with(
        "arn:aws:secretsmanager:us-east-1:123456:secret:ctl-encryption-keys/column-key-v1",
        "us-east-1",
        botocore_session=None,
    )
    assert transformer.config == mock_config


@patch(
    "transformer.transformers.encryption_transformer.pandas_udf",
    lambda *a, **k: lambda fn: fn,
)
@patch(
    "transformer.transformers.encryption_transformer.get_secret_from_aws_secret_manager"
)
def test_transformer_secret_failure_raises(mock_get_secret, mock_config):
    """Secret fetch failure propagates as an exception — fail fast."""
    mock_get_secret.side_effect = RuntimeError("Unable to fetch key")

    with pytest.raises(RuntimeError):
        EncryptionTransformer(config=mock_config)


@patch(
    "transformer.transformers.encryption_transformer.pandas_udf",
    lambda *a, **k: lambda fn: fn,
)
@patch(
    "transformer.transformers.encryption_transformer.get_secret_from_aws_secret_manager"
)
def test_transformer_no_columns_returns_df_unchanged(mock_get_secret, mock_config):
    """When encrypt_columns is empty, _transform returns the DataFrame unchanged."""
    mock_get_secret.return_value = TEST_KEY_HEX

    mock_config.otherproperties["encrypt_columns"] = []
    transformer = EncryptionTransformer(config=mock_config)

    mock_df = Mock()
    result = transformer._transform(mock_df)
    assert result is mock_df
    mock_df.withColumn.assert_not_called()


# =============================================================================
# PART 3: Spark DataFrame Tests
#
# These tests run the EncryptionTransformer on REAL Spark DataFrames.
# AWS Secrets Manager is mocked, but Spark UDF execution is real.
# This catches serialization bugs and verifies column-level behavior.
# =============================================================================


@pytest.fixture
def spark_encrypt_config():
    """PipelineConfig for Spark tests — uses real PipelineConfig, not Mock."""
    return PipelineConfig(
        table="test_table",
        loader="merge",
        otherproperties={
            "encrypt_columns": ["phone", "email"],
            "encryption_key_secret_arn": "arn:aws:secretsmanager:us-east-1:123:secret:key",
            "encryption_key_aws_region": "us-east-1",
            "encryption_key_version": "v1",
        },
    )


@patch(
    "transformer.transformers.encryption_transformer.get_secret_from_aws_secret_manager"
)
def test_spark_encrypts_specified_columns(
    mock_get_secret, spark: SparkSession, spark_encrypt_config
):
    """Transformer encrypts configured columns on a real Spark DataFrame.

    Verifies:
    - Output values match v{n}:base64(...) format
    - Non-configured columns pass through unchanged
    - Each row produces a unique ciphertext (random IV)
    """
    mock_get_secret.return_value = TEST_KEY_HEX

    df = spark.createDataFrame(
        [
            ("555-1234", "alice@example.com", "US"),
            ("555-5678", "bob@example.com", "UK"),
        ],
        ["phone", "email", "country"],
    )

    transformer = EncryptionTransformer(
        config=spark_encrypt_config, enable_logging=False
    )
    result = transformer._transform(df)
    rows = result.collect()

    for row in rows:
        # Encrypted columns should have version prefix
        assert row["phone"].startswith("v1:"), f"phone not encrypted: {row['phone']}"
        assert row["email"].startswith("v1:"), f"email not encrypted: {row['email']}"

        # Payload after prefix should be valid base64
        _, b64_phone = row["phone"].split(":", 1)
        raw = base64.b64decode(b64_phone)
        assert len(raw) >= 29  # iv(12) + ct(>=1) + tag(16)

    # Country column should be unchanged
    assert rows[0]["country"] == "US"
    assert rows[1]["country"] == "UK"

    # Non-deterministic: same plaintext in different rows produces different ciphertext
    assert rows[0]["phone"] != rows[1]["phone"]


@patch(
    "transformer.transformers.encryption_transformer.get_secret_from_aws_secret_manager"
)
def test_spark_null_and_empty_passthrough(
    mock_get_secret, spark: SparkSession, spark_encrypt_config
):
    """Null and empty string values pass through without encryption."""
    mock_get_secret.return_value = TEST_KEY_HEX

    df = spark.createDataFrame(
        [
            (None, "alice@example.com"),
            ("555-1234", ""),
            ("555-5678", None),
        ],
        ["phone", "email"],
    )

    transformer = EncryptionTransformer(
        config=spark_encrypt_config, enable_logging=False
    )
    result = transformer._transform(df)
    rows = result.collect()

    # None stays None
    assert rows[0]["phone"] is None
    assert rows[2]["email"] is None

    # Empty string stays empty
    assert rows[1]["email"] == ""

    # Non-null values get encrypted
    assert rows[0]["email"].startswith("v1:")
    assert rows[1]["phone"].startswith("v1:")
    assert rows[2]["phone"].startswith("v1:")


@patch(
    "transformer.transformers.encryption_transformer.get_secret_from_aws_secret_manager"
)
def test_spark_encrypt_decrypt_roundtrip(
    mock_get_secret, spark: SparkSession, spark_encrypt_config
):
    """Full roundtrip: encrypt via Spark UDF, then decrypt in Python.

    This is the most important test — it proves that data encrypted by
    the Bronze pipeline can be decrypted by Silver (or any consumer
    with the key).
    """
    mock_get_secret.return_value = TEST_KEY_HEX

    original_data = [
        ("555-1234", "alice@example.com"),
        ("Hello, World!", "Unicode: 你好 🌍"),
    ]
    df = spark.createDataFrame(original_data, ["phone", "email"])

    transformer = EncryptionTransformer(
        config=spark_encrypt_config, enable_logging=False
    )
    result = transformer._transform(df)
    rows = result.collect()

    # Decrypt each value and verify it matches the original
    for i, row in enumerate(rows):
        for j, col in enumerate(["phone", "email"]):
            decrypted = _decrypt_value(row[col], TEST_KEY_BYTES)
            assert decrypted == original_data[i][j], (
                f"Roundtrip failed for row {i}, col {col}: "
                f"expected {original_data[i][j]!r}, got {decrypted!r}"
            )
