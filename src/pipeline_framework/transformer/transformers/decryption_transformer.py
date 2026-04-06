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
from databricks.sdk.runtime import dbutils

from utils.decrypt_strategy import (
    AES256CBCDecryptStrategy,
    ChimeraEnvelopeDecryptStrategy,
    DecryptionContext,
)
from utils.secret_manager import get_secret

logger = logging.getLogger(__name__)


def _create_kms_client(service_credential: str, region: str):
    """Create a boto3 KMS client using a Unity Catalog service credential."""
    import boto3

    try:
        from databricks.sdk.credentials import ServiceCredentialProvider

        botocore_session = ServiceCredentialProvider(service_credential)
    except ImportError:
        from dbruntime import dbutils as _dbutils

        botocore_session = _dbutils.credentials.getServiceCredentialsProvider(
            service_credential
        )

    session = boto3.Session(botocore_session=botocore_session, region_name=region)
    return session.client("kms")


class DecryptionTransformer(BaseTransformer):
    """Decrypts specified columns using a configurable strategy.

    Supported strategies (via ``decrypt_strategy`` in otherproperties):

    ``aes256cbc`` (default)
        Wakanda's AES-256-CBC format.  Requires:
          - encryption_key_secret_arn, encryption_key_aws_region

    ``chimera_envelope``
        Chimera's envelope encryption (AES-256-GCM + KMS).  Requires:
          - chimera_service_credential, chimera_kms_region
          - chimera_encryption_context (optional dict)
    """

    def __init__(
        self,
        config: PipelineConfig,
        enable_logging: bool = True,
    ):
        self.config = config
        self.enable_logging = enable_logging

        strategy_name = config.otherproperties.get("decrypt_strategy", "aes256cbc")

        if strategy_name == "chimera_envelope":
            strategy = self._build_chimera_strategy(config)
        else:
            strategy = self._build_cbc_strategy(config)

        dc = DecryptionContext(strategy=strategy)

        def decrypt(payload: str) -> str:
            return dc.decrypt_ctl_payload(encrypted_payload=payload)

        @pandas_udf("string")
        def decrypt_batch(payloads: pd.Series) -> pd.Series:
            return payloads.apply(decrypt)

        self._decrypt_udf = decrypt_batch

    @staticmethod
    def _build_cbc_strategy(config: PipelineConfig) -> AES256CBCDecryptStrategy:
        secret_arn = config.otherproperties.get("encryption_key_secret_arn", "")
        aws_region = config.otherproperties.get("encryption_key_aws_region", "")

        service_credential_name = config.otherproperties.get(
            "service_credential_name", ""
        )
        # 3. Call the secret manager utility
        encryption_key = get_secret(
            aws_secret_arn=secret_arn,
            aws_region=aws_region,
            dbutils=dbutils,
            service_credential_name=service_credential_name,
        )

        return AES256CBCDecryptStrategy(encryption_key=encryption_key)
        return AES256CBCDecryptStrategy(encryption_key=encryption_key)

    @staticmethod
    def _build_chimera_strategy(
        config: PipelineConfig,
    ) -> ChimeraEnvelopeDecryptStrategy:
        props = config.otherproperties
        # Capture only serializable values (strings) in the factory closure.
        # The boto3 client is created lazily on the executor, avoiding
        # serialization of non-picklable boto3 objects across the JVM boundary.
        credential = props["chimera_service_credential"]
        region = props.get("chimera_kms_region", "us-east-1")

        def kms_factory():
            return _create_kms_client(service_credential=credential, region=region)

        return ChimeraEnvelopeDecryptStrategy(
            kms_client_factory=kms_factory,
            encryption_context=props.get("chimera_encryption_context", {}),
        )

    def _transform(self, df: DataFrame) -> DataFrame:
        columns_to_decrypt = self.config.otherproperties.get("decrypt_columns", [])
        if not columns_to_decrypt:
            if self.enable_logging:
                logger.info("No columns configured for decryption")
            return df
        decrypt_udf = self._decrypt_udf
        for column in columns_to_decrypt:
            if self.enable_logging:
                logger.info(f"  Decrypting column: {column}")
            df = df.withColumn(column, decrypt_udf(F.col(column)))
        return df
