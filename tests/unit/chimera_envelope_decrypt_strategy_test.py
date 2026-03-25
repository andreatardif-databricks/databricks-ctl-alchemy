"""
Tests for ChimeraEnvelopeDecryptStrategy.

Test Organization:
==================
1. Core Crypto Tests (test_decrypt_*)
   - Use REAL AES-256-GCM operations with known test vectors
   - Verify envelope parsing, passthrough, and decryption correctness
   - No AWS mocking needed — KMS is mocked at the client level

2. DEK Cache Tests (test_cache_*)
   - Verify LRU cache behavior, TTL expiry, and eviction

Why These Tests Matter:
=======================
- Chimera data arrives as opaque JSON envelopes; incorrect parsing = data loss
- DEK cache is critical for performance (avoids KMS call per row)
- GCM auth tag splitting must match Chimera's Go gcm.Seal() convention
"""

# ruff: noqa: S101, S105, E402
import base64
import json
import os
import sys
import time
from unittest.mock import MagicMock, patch

import pytest
from Crypto.Cipher import AES

# Add paths (same pattern as decryption_transformer_test.py)
utils_path = os.path.join(os.path.dirname(__file__), "..", "..", "src")
sys.path.insert(0, utils_path)

from utils.decrypt_strategy import ChimeraEnvelopeDecryptStrategy

# =============================================================================
# Test Helpers
# =============================================================================

# 32-byte AES-256 key for testing — NOT a production secret
TEST_DEK = os.urandom(32)


def _make_envelope(plaintext: str, dek: bytes = TEST_DEK) -> tuple[str, bytes]:
    """Create a Chimera-format envelope for testing.

    Returns (envelope_json_string, encrypted_dek_bytes).
    The encrypted_dek is fake (just random bytes) since we mock KMS.
    """
    iv = os.urandom(12)
    cipher = AES.new(dek, AES.MODE_GCM, nonce=iv)
    ciphertext, tag = cipher.encrypt_and_digest(plaintext.encode("utf-8"))

    # Chimera convention: ciphertext || tag concatenated
    sealed = ciphertext + tag

    encrypted_dek = os.urandom(32)  # fake wrapped DEK

    envelope = {
        "version": 1,
        "encrypted_dek": base64.b64encode(encrypted_dek).decode(),
        "iv": base64.b64encode(iv).decode(),
        "ciphertext": base64.b64encode(sealed).decode(),
        "algorithm": "AES-256-GCM",
    }
    return json.dumps(envelope), encrypted_dek


def _mock_kms_client(dek: bytes = TEST_DEK) -> MagicMock:
    """Create a mock KMS client that returns the test DEK."""
    client = MagicMock()
    client.decrypt.return_value = {"Plaintext": dek}
    return client


# =============================================================================
# PART 1: Core Crypto Tests
# =============================================================================


def test_decrypt_valid_envelope():
    """Valid v1 envelope decrypts to original plaintext."""
    kms = _mock_kms_client()
    strategy = ChimeraEnvelopeDecryptStrategy(kms_client=kms)

    envelope_str, _ = _make_envelope("Hello, Chimera!")
    result = strategy.decrypt_ctl_payload(encrypted_payload=envelope_str)

    assert result == "Hello, Chimera!"
    kms.decrypt.assert_called_once()


def test_decrypt_unicode():
    """Envelope with Unicode content decrypts correctly."""
    kms = _mock_kms_client()
    strategy = ChimeraEnvelopeDecryptStrategy(kms_client=kms)

    envelope_str, _ = _make_envelope("Unicode: 你好 🌍")
    result = strategy.decrypt_ctl_payload(encrypted_payload=envelope_str)

    assert result == "Unicode: 你好 🌍"


def test_decrypt_with_encryption_context():
    """Encryption context is passed through to KMS."""
    kms = _mock_kms_client()
    enc_ctx = {"purpose": "form_submission", "affiliate_id": "ctl"}
    strategy = ChimeraEnvelopeDecryptStrategy(
        kms_client=kms, encryption_context=enc_ctx
    )

    envelope_str, _ = _make_envelope("test")
    strategy.decrypt_ctl_payload(encrypted_payload=envelope_str)

    call_kwargs = kms.decrypt.call_args[1]
    assert call_kwargs["EncryptionContext"] == enc_ctx


def test_passthrough_none():
    """None returns empty string."""
    kms = _mock_kms_client()
    strategy = ChimeraEnvelopeDecryptStrategy(kms_client=kms)
    assert strategy.decrypt_ctl_payload(encrypted_payload=None) == ""


def test_passthrough_empty():
    """Empty string returns empty string."""
    kms = _mock_kms_client()
    strategy = ChimeraEnvelopeDecryptStrategy(kms_client=kms)
    assert strategy.decrypt_ctl_payload(encrypted_payload="") == ""


def test_passthrough_plaintext():
    """Non-JSON string passes through unchanged."""
    kms = _mock_kms_client()
    strategy = ChimeraEnvelopeDecryptStrategy(kms_client=kms)
    assert (
        strategy.decrypt_ctl_payload(encrypted_payload="just plain text")
        == "just plain text"
    )
    kms.decrypt.assert_not_called()


def test_passthrough_non_envelope_json():
    """JSON without envelope keys passes through unchanged."""
    kms = _mock_kms_client()
    strategy = ChimeraEnvelopeDecryptStrategy(kms_client=kms)
    payload = '{"name": "Alice", "age": 30}'
    assert strategy.decrypt_ctl_payload(encrypted_payload=payload) == payload
    kms.decrypt.assert_not_called()


def test_passthrough_invalid_json():
    """Invalid JSON starting with { passes through unchanged."""
    kms = _mock_kms_client()
    strategy = ChimeraEnvelopeDecryptStrategy(kms_client=kms)
    assert (
        strategy.decrypt_ctl_payload(encrypted_payload="{not valid json")
        == "{not valid json"
    )


def test_unsupported_version_raises():
    """Envelope with unsupported version raises ValueError."""
    kms = _mock_kms_client()
    strategy = ChimeraEnvelopeDecryptStrategy(kms_client=kms)

    envelope = json.dumps(
        {
            "version": 99,
            "encrypted_dek": base64.b64encode(b"x").decode(),
            "iv": base64.b64encode(b"x").decode(),
            "ciphertext": base64.b64encode(b"x").decode(),
        }
    )
    with pytest.raises(ValueError, match="Unsupported Chimera envelope version: 99"):
        strategy.decrypt_ctl_payload(encrypted_payload=envelope)


def test_decrypt_text_raises():
    """decrypt_text is not supported — must use decrypt_ctl_payload."""
    kms = _mock_kms_client()
    strategy = ChimeraEnvelopeDecryptStrategy(kms_client=kms)
    with pytest.raises(NotImplementedError):
        strategy.decrypt_text(iv="x", encrypted_text="y")


def test_encrypt_text_raises():
    """encrypt_text is not supported — Chimera owns encryption."""
    kms = _mock_kms_client()
    strategy = ChimeraEnvelopeDecryptStrategy(kms_client=kms)
    with pytest.raises(NotImplementedError):
        strategy.encrypt_text(iv="x", text="y")


# =============================================================================
# PART 2: DEK Cache Tests
# =============================================================================


def test_cache_hit_avoids_kms_call():
    """Second decrypt with same DEK uses cache, doesn't call KMS again."""
    kms = _mock_kms_client()
    strategy = ChimeraEnvelopeDecryptStrategy(kms_client=kms)

    envelope_str, _ = _make_envelope("cached")
    strategy.decrypt_ctl_payload(encrypted_payload=envelope_str)
    strategy.decrypt_ctl_payload(encrypted_payload=envelope_str)

    # KMS should only be called once — second call hits cache
    assert kms.decrypt.call_count == 1


def test_cache_ttl_expiry():
    """DEK cache entries expire after TTL (5 minutes)."""
    kms = _mock_kms_client()
    strategy = ChimeraEnvelopeDecryptStrategy(kms_client=kms)

    envelope_str, _ = _make_envelope("ttl-test")

    strategy.decrypt_ctl_payload(encrypted_payload=envelope_str)
    assert kms.decrypt.call_count == 1

    # Advance time past TTL
    with patch("utils.decrypt_strategy.time") as mock_time:
        mock_time.time.return_value = time.time() + 301
        strategy.decrypt_ctl_payload(encrypted_payload=envelope_str)

    assert kms.decrypt.call_count == 2


def test_cache_eviction_at_capacity():
    """Oldest cache entry is evicted when cache reaches max size."""
    kms = _mock_kms_client()
    strategy = ChimeraEnvelopeDecryptStrategy(kms_client=kms, cache_maxsize=2)

    # Fill cache with 2 entries
    env1, _ = _make_envelope("first")
    env2, _ = _make_envelope("second")
    strategy.decrypt_ctl_payload(encrypted_payload=env1)
    strategy.decrypt_ctl_payload(encrypted_payload=env2)
    assert kms.decrypt.call_count == 2

    # Third entry should evict the first
    env3, _ = _make_envelope("third")
    strategy.decrypt_ctl_payload(encrypted_payload=env3)
    assert kms.decrypt.call_count == 3

    # Re-decrypt first envelope — should miss cache (was evicted)
    strategy.decrypt_ctl_payload(encrypted_payload=env1)
    assert kms.decrypt.call_count == 4


def test_kms_failure_propagates():
    """KMS errors propagate to the caller."""
    kms = MagicMock()
    kms.decrypt.side_effect = RuntimeError("KMS unavailable")
    strategy = ChimeraEnvelopeDecryptStrategy(kms_client=kms)

    envelope_str, _ = _make_envelope("fail")
    with pytest.raises(RuntimeError, match="KMS unavailable"):
        strategy.decrypt_ctl_payload(encrypted_payload=envelope_str)


# =============================================================================
# PART 3: Lazy KMS Client Factory Tests
# =============================================================================


def test_factory_creates_client_lazily():
    """KMS client factory is NOT called at init — only on first decrypt."""
    kms = _mock_kms_client()
    factory = MagicMock(return_value=kms)

    strategy = ChimeraEnvelopeDecryptStrategy(kms_client_factory=factory)
    factory.assert_not_called()

    envelope_str, _ = _make_envelope("lazy")
    strategy.decrypt_ctl_payload(encrypted_payload=envelope_str)
    factory.assert_called_once()

    # Second decrypt reuses the same client (factory not called again)
    env2, _ = _make_envelope("lazy2")
    strategy.decrypt_ctl_payload(encrypted_payload=env2)
    factory.assert_called_once()


def test_factory_passthrough_skips_client_creation():
    """Passthrough values (plaintext, None) don't trigger factory call."""
    factory = MagicMock()
    strategy = ChimeraEnvelopeDecryptStrategy(kms_client_factory=factory)

    strategy.decrypt_ctl_payload(encrypted_payload="plain text")
    strategy.decrypt_ctl_payload(encrypted_payload="")
    strategy.decrypt_ctl_payload(encrypted_payload=None)

    factory.assert_not_called()


def test_requires_client_or_factory():
    """Must provide either kms_client or kms_client_factory."""
    with pytest.raises(ValueError, match="Provide either"):
        ChimeraEnvelopeDecryptStrategy()
