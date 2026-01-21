import logging
import os
import sys

import pyspark.sql.functions as F
from config.pipeline_config import PipelineConfig
from pyspark.sql import DataFrame
from transformer.base_transformer import BaseTransformer

sys.path.append(os.path.abspath(".."))
from utils.decrypt_strategy import AES256CBCDecryptStrategy, DecryptionContext
from utils.secret_manager import get_secret_from_aws_secret_manager

logger = logging.getLogger(__name__)


class DecryptionTransformer(BaseTransformer):
    def __init__(
        self,
        config: PipelineConfig,
        transformer_config: list = None,
        enable_logging: bool = True,
    ):
        self.config = config
        self.decrypt_config = transformer_config
        self.encryption_key_secret_arn = config.otherproperties.get(
            "encryption_key_secret_arn", ""
        )
        self.encryption_key_aws_region = config.otherproperties.get(
            "encryption_key_aws_region", ""
        )
        self.enable_logging = enable_logging
        encryption_key = get_secret_from_aws_secret_manager(
            self.encryption_key_secret_arn, self.encryption_key_aws_region
        )
        aes_dc = DecryptionContext(
            strategy=AES256CBCDecryptStrategy(encryption_key=encryption_key)
        )

        def decrypt(payload: str) -> str:
            return aes_dc.decrypt_ctl_payload(encrypted_payload=payload)

        self._decrypt_udf = F.udf(decrypt, "string")

    def _transform(self, df: DataFrame) -> DataFrame:
        columns_to_decrypt = self.decrypt_config.get("columns", [])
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
