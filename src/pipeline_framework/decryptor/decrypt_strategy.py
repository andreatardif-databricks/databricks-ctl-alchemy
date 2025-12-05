import base64
import json
import logging
import sys
from abc import ABC, abstractmethod
from logging import Logger

from Crypto.Cipher import AES
from Crypto.Util.Padding import pad, unpad

from decryptor._version import __git_commit_hash__, __version__

logger = logging.getLogger(__name__)
logging.basicConfig(
    stream=sys.stdout,
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)


class DecryptStrategy(ABC):
    BLOCK_SIZE = 16

    def __init__(self):
        version = self.get_version() if hasattr(self, "get_version") else __version__
        commit = (
            self.get_git_commit_hash()
            if hasattr(self, "get_git_commit_hash")
            else __git_commit_hash__
        )
        logger.info(
            f"Initialized {self.__class__.__name__} with version: {version}, commit: {commit}"
        )

    @abstractmethod
    def decrypt_text(self, *, iv: str, encrypted_text: str) -> str:
        raise NotImplementedError("This method isn't implemented")

    @abstractmethod
    def decrypt_ctl_payload(self, *, encrypted_payload: str) -> str:
        raise NotImplementedError("This method isn't implemented")

    @abstractmethod
    def encrypt_text(self, *, iv: str, text: str) -> str:
        raise NotImplementedError("This method isn't implemented")

    def get_version(self) -> str:
        return __version__

    def get_git_commit_hash(self) -> str:
        return __git_commit_hash__


class DecryptionContext:
    def __init__(self, *, strategy: DecryptStrategy):
        self.decryption_strategy = strategy

    def decrypt_text(self, *, iv: str, encrypted_text: str) -> str:
        return self.decryption_strategy.decrypt_text(
            iv=iv, encrypted_text=encrypted_text
        )

    def decrypt_ctl_payload(self, *, encrypted_payload: str) -> str:
        return self.decryption_strategy.decrypt_ctl_payload(
            encrypted_payload=encrypted_payload
        )

    def encrypt_text(self, *, iv: str, text: str) -> str:
        return self.decryption_strategy.encrypt_text(iv=iv, text=text)

    def get_version(self) -> str:
        return self.decryption_strategy.get_version()

    def get_git_commit_hash(self) -> str:
        return self.decryption_strategy.get_git_commit_hash()


class AES256CBCDecryptStrategy(DecryptStrategy):
    CIPHER_STRING = "aes256cbc#v0#"
    logger = logging.getLogger(__name__)

    def __init__(self, *, encryption_key: str, logger: Logger | None = logger):
        super().__init__()
        if encryption_key is None or encryption_key == "":
            raise ValueError("Encryption key can't be empty")
        self.__encryption_key = bytes.fromhex(encryption_key)
        self.__logger = logger

    def decrypt_text(self, *, iv: str, encrypted_text: str) -> str:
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
        if encrypted_payload is None or encrypted_payload == "":
            return ""
        elif not encrypted_payload.startswith(self.CIPHER_STRING):
            return encrypted_payload
        try:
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
        if text is None:
            text = ""
        key = self.__encryption_key
        iv_b64 = base64.b64decode(iv)
        data = pad(text.encode("UTF-8"), self.BLOCK_SIZE)
        cipher = AES.new(key=key, mode=AES.MODE_CBC, iv=iv_b64)
        encrypted = cipher.encrypt(data)

        return base64.b64encode(encrypted).decode("utf-8")
