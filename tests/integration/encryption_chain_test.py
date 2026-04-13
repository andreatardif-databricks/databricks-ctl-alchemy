"""
INT-10: Field-Level Encryption — Decrypt → Encrypt Transformer Chain

Tests that the full Bronze encryption pipeline works end-to-end:
1. Create a DataFrame with AES-256-CBC encrypted values (Wakanda format)
2. Chain decryption + encryption via the transformer factory
3. Verify output is in Alchemy's AES-256-GCM format (v1:base64(...))
4. Verify the encrypted output can be decrypted back to the original plaintext

This mirrors the real Bronze pipeline flow:
    Raw (CBC-encrypted) → decrypt → encrypt (GCM) → Bronze table

Why this test matters:
- Proves the factory wires both transformers correctly in sequence
- Catches any column-name conflicts between decrypt and encrypt configs
- Verifies plaintext is never lost in the handoff between transformers
- Tests that null/empty values survive the chain without errors
"""

# ruff: noqa: S101, S105, E402
import base64
import os
from unittest.mock import patch

from Crypto.Cipher import AES
from config.pipeline_config import PipelineConfig
from pyspark.sql import SparkSession
from transformer.transformer_factory import create_transformer_pipeline

# =============================================================================
# Test Constants
# =============================================================================

# CBC key for decryption (Wakanda format) — NOT a production secret
CBC_KEY_HEX = "6E327234753778214125442A472D4B6150645367566B59703373367638792F42"
CBC_KEY_BYTES = bytes.fromhex(CBC_KEY_HEX)

# GCM key for re-encryption (Alchemy format) — NOT a production secret
GCM_KEY_BYTES = os.urandom(32)
GCM_KEY_HEX = GCM_KEY_BYTES.hex()


def _cbc_encrypt(plaintext: str, key: bytes = CBC_KEY_BYTES) -> str:
    """Produce a Wakanda-format CBC encrypted payload for test input."""
    from Crypto.Util.Padding import pad

    iv = os.urandom(16)
    cipher = AES.new(key, AES.MODE_CBC, iv=iv)
    ct = cipher.encrypt(pad(plaintext.encode("utf-8"), 16))
    iv_b64 = base64.b64encode(iv).decode()
    ct_b64 = base64.b64encode(ct).decode()
    return f'aes256cbc#v0#{{"iv":"{iv_b64}","ct":"{ct_b64}"}}'


def _gcm_decrypt(encrypted: str, key: bytes = GCM_KEY_BYTES) -> str:
    """Decrypt an Alchemy-format GCM encrypted value."""
    _, b64_payload = encrypted.split(":", 1)
    raw = base64.b64decode(b64_payload)
    iv, ct, tag = raw[:12], raw[12:-16], raw[-16:]
    cipher = AES.new(key, AES.MODE_GCM, nonce=iv)
    return cipher.decrypt_and_verify(ct, tag).decode("utf-8")


# =============================================================================
# Integration Tests
# =============================================================================


@patch(
    "transformer.transformers.encryption_transformer.get_secret_from_aws_secret_manager"
)
@patch("transformer.transformers.decryption_transformer.get_secret")
def test_int10_decrypt_encrypt_chain(
    mock_decrypt_secret,
    mock_encrypt_secret,
    spark: SparkSession,
    integration_config: PipelineConfig,
):
    """
    INT-10: Verifies the Factory correctly builds a Decrypt → Encrypt pipeline.

    Flow: CBC-encrypted input → DecryptionTransformer → EncryptionTransformer → GCM-encrypted output
    """
    mock_decrypt_secret.return_value = CBC_KEY_HEX
    mock_encrypt_secret.return_value = GCM_KEY_HEX

    # Config: shared otherproperties for both transformers
    integration_config.otherproperties = {
        # Decryption config (CBC)
        "decrypt_columns": ["phone", "submission"],
        "encryption_key_secret_arn": "arn:aws:secretsmanager:us-east-1:123:secret:cbc-key",
        "encryption_key_aws_region": "us-east-1",
        # Encryption config (GCM)
        "encrypt_columns": ["phone", "submission"],
        "encryption_key_version": "v1",
    }

    integration_config.decrypt_config = {"decrypt_columns": ["phone", "submission"]}
    # Input: CBC-encrypted values + one non-encrypted column
    encrypted_phone = _cbc_encrypt("555-1234")
    encrypted_submission = _cbc_encrypt("My form response with PII")

    df = spark.createDataFrame(
        [
            (1, encrypted_phone, encrypted_submission, "US"),
            (2, None, "", "UK"),  # null + empty edge cases
        ],
        ["id", "phone", "submission", "country"],
    )

    # Build pipeline via factory — same path as real pipeline config
    pipeline = create_transformer_pipeline(
        ["decryption", "encryption"], integration_config
    )
    result = pipeline.transform()(df)
    rows = result.collect()

    # --- Row 1: encrypted values should be re-encrypted in GCM format ---
    assert rows[0]["phone"].startswith("v1:"), "Phone not re-encrypted"
    assert rows[0]["submission"].startswith("v1:"), "Submission not re-encrypted"

    # Decrypt GCM output and verify it matches the original plaintext
    assert _gcm_decrypt(rows[0]["phone"]) == "555-1234"
    assert _gcm_decrypt(rows[0]["submission"]) == "My form response with PII"

    # --- Row 2: null/empty values survive the chain ---
    # Note: DecryptionTransformer converts None → "" (existing AES256CBC behavior),
    # then EncryptionTransformer passes "" through unchanged.
    assert rows[1]["phone"] == "", "Null→empty should pass through both transformers"
    assert rows[1]["submission"] == "", "Empty string should pass through"

    # --- Non-configured columns unchanged ---
    assert rows[0]["country"] == "US"
    assert rows[1]["country"] == "UK"
    assert rows[0]["id"] == 1
    assert rows[1]["id"] == 2


@patch(
    "transformer.transformers.encryption_transformer.get_secret_from_aws_secret_manager"
)
@patch("transformer.transformers.decryption_transformer.get_secret")
def test_int10_plaintext_passthrough_in_chain(
    mock_decrypt_secret,
    mock_encrypt_secret,
    spark: SparkSession,
    integration_config: PipelineConfig,
):
    """
    INT-10b: Plaintext values (no CBC prefix) pass through decryption unchanged,
    then get encrypted by the encryption transformer.

    This handles the migration case where some rows are already plaintext.
    """
    mock_decrypt_secret.return_value = CBC_KEY_HEX
    mock_encrypt_secret.return_value = GCM_KEY_HEX

    integration_config.otherproperties = {
        "decrypt_columns": ["email"],
        "encryption_key_secret_arn": "arn:aws:secretsmanager:us-east-1:123:secret:key",
        "encryption_key_aws_region": "us-east-1",
        "encryption_key_service_credential": "test-credential",
        "encrypt_columns": ["email"],
        "encryption_key_version": "v2",
    }
    integration_config.decrypt_config = {"decrypt_columns": ["email"]}

    df = spark.createDataFrame(
        [
            ("alice@example.com",),  # plaintext — no CBC prefix
            (_cbc_encrypt("bob@example.com"),),  # CBC-encrypted
        ],
        ["email"],
    )

    pipeline = create_transformer_pipeline(
        ["decryption", "encryption"], integration_config
    )
    result = pipeline.transform()(df)
    rows = result.collect()

    # Both should now be GCM-encrypted with v2 prefix
    assert rows[0]["email"].startswith("v2:")
    assert rows[1]["email"].startswith("v2:")

    # Decrypt and verify originals
    assert _gcm_decrypt(rows[0]["email"], GCM_KEY_BYTES) == "alice@example.com"
    assert _gcm_decrypt(rows[1]["email"], GCM_KEY_BYTES) == "bob@example.com"
