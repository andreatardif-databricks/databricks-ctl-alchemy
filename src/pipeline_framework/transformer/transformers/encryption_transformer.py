import base64
import logging
import os
import sys

import pandas as pd
import pyspark.sql.functions as F
from config.pipeline_config import PipelineConfig
from pyspark.sql import DataFrame
from pyspark.sql.functions import pandas_udf
from transformer.base_transformer import BaseTransformer

sys.path.append(os.path.abspath(".."))
from utils.secret_manager import get_secret_from_aws_secret_manager

logger = logging.getLogger(__name__)


class EncryptionTransformer(BaseTransformer):
    """Encrypts specified columns with AES-256-GCM.

    Output format per value:  ``v{n}:base64(iv || ciphertext || tag)``

    The version prefix lets downstream consumers (e.g. Silver decryption)
    resolve which key was used without trial-and-error.

    Config (via otherproperties):
        encrypt_columns:              list[str]  — columns to encrypt
        encryption_key_secret_arn:    str        — Secrets Manager ARN for the AES-256 key
        encryption_key_aws_region:    str        — AWS region (default: us-east-1)
        encryption_key_version:       str        — version prefix (default: "v1")
        encryption_service_credential: str       — optional UC service credential name
    """

    def __init__(
        self,
        config: PipelineConfig,
        enable_logging: bool = True,
    ):
        self.config = config
        self.enable_logging = enable_logging

        props = config.otherproperties
        secret_arn = props["encryption_key_secret_arn"]
        aws_region = props.get("encryption_key_aws_region", "us-east-1")

        botocore_session = None
        service_credential = props.get("encryption_service_credential")
        if service_credential:
            botocore_session = self._get_credential_provider(service_credential)

        key_hex = get_secret_from_aws_secret_manager(
            secret_arn, aws_region, botocore_session=botocore_session
        )
        alchemy_key = bytes.fromhex(key_hex)
        key_version = props.get("encryption_key_version", "v1")

        def _encrypt_one(plaintext: str) -> str:
            if not plaintext:
                return plaintext
            from Crypto.Cipher import AES

            iv = os.urandom(12)
            cipher = AES.new(alchemy_key, AES.MODE_GCM, nonce=iv)
            ct, tag = cipher.encrypt_and_digest(plaintext.encode("utf-8"))
            payload = base64.b64encode(iv + ct + tag).decode("ascii")
            return f"{key_version}:{payload}"

        @pandas_udf("string")
        def encrypt_batch(payloads: pd.Series) -> pd.Series:
            return payloads.apply(_encrypt_one)

        self._encrypt_udf = encrypt_batch

    @staticmethod
    def _get_credential_provider(credential_name: str):
        try:
            from databricks.sdk.credentials import ServiceCredentialProvider

            return ServiceCredentialProvider(credential_name)
        except ImportError:
            from dbruntime import dbutils as _dbutils

            return _dbutils.credentials.getServiceCredentialsProvider(credential_name)

    def _transform(self, df: DataFrame) -> DataFrame:
        columns_to_encrypt = self.config.otherproperties.get("encrypt_columns", [])
        if not columns_to_encrypt:
            if self.enable_logging:
                logger.info("No columns configured for encryption")
            return df
        encrypt_udf = self._encrypt_udf
        for column in columns_to_encrypt:
            if self.enable_logging:
                logger.info(f"  Encrypting column: {column}")
            df = df.withColumn(column, encrypt_udf(F.col(column)))
        return df
