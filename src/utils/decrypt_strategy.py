"""Decryption strategies for AES-256-CBC encrypted payloads.

This module provides a Strategy pattern implementation for encrypting and
decrypting data using AES-256-CBC. It's designed to handle CTL's specific
payload format used across the data platform.

CTL Payload Format:
    aes256cbc#v0#{"iv":"<base64>","ct":"<base64>"}

    - Prefix: "aes256cbc#v0#" identifies the encryption algorithm and version
    - iv: Initialization vector (16 bytes, base64-encoded)
    - ct: Ciphertext (base64-encoded)

The prefix allows the system to:
    1. Identify encrypted vs plaintext data (critical during migrations)
    2. Support versioned encryption schemes (future algorithms can use v1, v2, etc.)
    3. Safely pass through unencrypted data unchanged

Usage:
    from utils.decrypt_strategy import AES256CBCDecryptStrategy, DecryptionContext

    # Create strategy with encryption key (hex-encoded 32-byte key)
    strategy = AES256CBCDecryptStrategy(encryption_key="<64-char-hex-string>")
    context = DecryptionContext(strategy=strategy)

    # Decrypt a CTL payload (handles prefix detection automatically)
    plaintext = context.decrypt_ctl_payload(encrypted_payload=payload)

    # For PySpark UDFs, use the strategy directly:
    def decrypt_udf(payload: str) -> str:
        return context.decrypt_ctl_payload(encrypted_payload=payload)
"""

import base64
import json
import logging
import sys
from abc import ABC, abstractmethod
from logging import Logger

from Crypto.Cipher import AES
from Crypto.Util.Padding import pad, unpad

logger = logging.getLogger(__name__)
logging.basicConfig(
    stream=sys.stdout,
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)


class DecryptStrategy(ABC):
    """Abstract base class for encryption/decryption strategies.

    Defines the interface for all encryption strategies. New algorithms
    (e.g., AES-256-GCM) would implement this interface.

    Attributes:
        BLOCK_SIZE: AES block size in bytes (16 for AES)
    """

    BLOCK_SIZE = 16

    @abstractmethod
    def decrypt_text(self, *, iv: str, encrypted_text: str) -> str:
        """Decrypt raw ciphertext using the provided IV.

        Args:
            iv: Base64-encoded initialization vector
            encrypted_text: Base64-encoded ciphertext

        Returns:
            Decrypted plaintext string
        """
        raise NotImplementedError("This method isn't implemented")

    @abstractmethod
    def decrypt_ctl_payload(self, *, encrypted_payload: str) -> str:
        """Decrypt a CTL-formatted payload (with prefix detection).

        This is the primary method for decrypting data. It handles:
        - Detecting the aes256cbc#v0# prefix
        - Parsing the JSON payload
        - Passing through plaintext unchanged

        Args:
            encrypted_payload: Either a CTL payload or plaintext

        Returns:
            Decrypted plaintext, or original string if not encrypted
        """
        raise NotImplementedError("This method isn't implemented")

    @abstractmethod
    def encrypt_text(self, *, iv: str, text: str) -> str:
        """Encrypt plaintext using the provided IV.

        Args:
            iv: Base64-encoded initialization vector
            text: Plaintext string to encrypt

        Returns:
            Base64-encoded ciphertext
        """
        raise NotImplementedError("This method isn't implemented")


class DecryptionContext:
    """Context class that delegates to a DecryptStrategy.

    Implements the Strategy pattern, allowing the encryption algorithm
    to be swapped at runtime without changing client code.

    Example:
        strategy = AES256CBCDecryptStrategy(encryption_key=key)
        context = DecryptionContext(strategy=strategy)
        plaintext = context.decrypt_ctl_payload(encrypted_payload=data)
    """

    def __init__(self, *, strategy: DecryptStrategy):
        self.decryption_strategy = strategy

    def decrypt_text(self, *, iv: str, encrypted_text: str) -> str:
        """Delegate to strategy's decrypt_text method."""
        return self.decryption_strategy.decrypt_text(
            iv=iv, encrypted_text=encrypted_text
        )

    def decrypt_ctl_payload(self, *, encrypted_payload: str) -> str:
        """Delegate to strategy's decrypt_ctl_payload method."""
        return self.decryption_strategy.decrypt_ctl_payload(
            encrypted_payload=encrypted_payload
        )

    def encrypt_text(self, *, iv: str, text: str) -> str:
        """Delegate to strategy's encrypt_text method."""
        return self.decryption_strategy.encrypt_text(iv=iv, text=text)


class AES256CBCDecryptStrategy(DecryptStrategy):
    """AES-256-CBC encryption/decryption strategy.

    Implements symmetric encryption using AES with a 256-bit key in CBC mode.
    This is the standard encryption used across CTL's data platform for
    encrypting PII and sensitive data.

    Security Notes:
        - Uses PKCS7 padding (standard for AES-CBC)
        - IV must be unique per encryption (generated by the encryptor)
        - Key should be retrieved from AWS Secrets Manager, not hardcoded

    Attributes:
        CIPHER_STRING: Prefix that identifies encrypted payloads ("aes256cbc#v0#")
    """

    # Prefix that identifies CTL-encrypted payloads
    # Format: aes256cbc#v0#{"iv":"...","ct":"..."}
    CIPHER_STRING = "aes256cbc#v0#"

    logger = logging.getLogger(__name__)

    def __init__(self, *, encryption_key: str, logger: Logger | None = logger):
        """Initialize with a hex-encoded 256-bit encryption key.

        Args:
            encryption_key: 64-character hex string (32 bytes = 256 bits)
            logger: Optional logger for error reporting

        Raises:
            ValueError: If encryption_key is empty or None
        """
        if encryption_key is None or encryption_key == "":
            raise ValueError("Encryption key can't be empty")
        self.__encryption_key = bytes.fromhex(encryption_key)
        self.__logger = logger

    def decrypt_text(self, *, iv: str, encrypted_text: str) -> str:
        """Decrypt AES-256-CBC ciphertext.

        Args:
            iv: Base64-encoded 16-byte initialization vector
            encrypted_text: Base64-encoded ciphertext

        Returns:
            Decrypted UTF-8 string, or error message if decryption fails
        """
        if encrypted_text is None or not encrypted_text:
            return ""
        try:
            key = self.__encryption_key
            iv_b64 = base64.b64decode(iv)
            encrypted_data_b64 = base64.b64decode(encrypted_text)

            cipher_decrypt = AES.new(key=key, mode=AES.MODE_CBC, iv=iv_b64)
            decrypted = cipher_decrypt.decrypt(encrypted_data_b64)

            return unpad(decrypted, self.BLOCK_SIZE).decode("utf-8")
        except Exception as e:
            self.__logger.exception(e)
            return f"Exception occurred: {e}"

    def decrypt_ctl_payload(self, *, encrypted_payload: str) -> str:
        """Decrypt a CTL-formatted encrypted payload.

        Handles three cases:
        1. Empty/None → returns empty string
        2. No prefix → returns original string (plaintext passthrough)
        3. Has prefix → parses JSON and decrypts

        The passthrough behavior is critical for:
        - Mixed-state data during encryption migrations
        - Tables with both encrypted and unencrypted rows
        - Backward compatibility with legacy data

        Args:
            encrypted_payload: String that may or may not be encrypted

        Returns:
            - Decrypted plaintext if payload has CTL prefix
            - Original string if no prefix (passthrough)
            - Error message if payload is malformed
        """
        if encrypted_payload is None or encrypted_payload == "":
            return ""
        elif not encrypted_payload.startswith(self.CIPHER_STRING):
            # No prefix = not encrypted, pass through unchanged
            return encrypted_payload
        try:
            # Parse JSON after the prefix
            parsed_data = json.loads(encrypted_payload[len(self.CIPHER_STRING) :])
        except json.decoder.JSONDecodeError:
            return "JSONDecodeError: wrong value format"
        if "ct" in parsed_data and "iv" in parsed_data:
            return self.decrypt_text(
                encrypted_text=parsed_data["ct"], iv=parsed_data["iv"]
            )
        else:
            return "Exception: wrong json format, expected 'ct' & 'iv' keys"

    def encrypt_text(self, *, iv: str, text: str) -> str:
        """Encrypt plaintext using AES-256-CBC.

        Note: This method encrypts raw text. To create a full CTL payload,
        the caller must prepend CIPHER_STRING and wrap in JSON.

        Args:
            iv: Base64-encoded 16-byte initialization vector
            text: Plaintext string to encrypt (None treated as empty string)

        Returns:
            Base64-encoded ciphertext
        """
        if text is None:
            text = ""
        key = self.__encryption_key
        iv_b64 = base64.b64decode(iv)
        data = pad(text.encode("UTF-8"), self.BLOCK_SIZE)
        cipher = AES.new(key=key, mode=AES.MODE_CBC, iv=iv_b64)
        encrypted = cipher.encrypt(data)

        return base64.b64encode(encrypted).decode("utf-8")
