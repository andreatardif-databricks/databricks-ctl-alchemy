"""
AES-256-CBC Decryption Transformer using Python UDF.

⚠️ PERFORMANCE NOTE: This implementation uses a Python UDF which is 20-150x slower
than the native Spark implementation. For production workloads with high volume:

    Use NativeDecryptionTransformer instead!

    See: docs/NATIVE_DECRYPTION_PERFORMANCE.md

This implementation is kept for:
  - Backward compatibility
  - Environments without Spark 3.5+ (requires IV parameter support)
  - Testing and validation

Performance comparison (30M decrypt operations):
  - Python UDF (this class): 5-7.5 minutes
  - Native Spark: 15-30 seconds (10-30x faster)
"""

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
    """
    DEPRECATED: Use NativeDecryptionTransformer for 10-30x better performance.

    This transformer uses a Python UDF that calls PyCrypto for AES-256-CBC decryption.
    It's significantly slower than native Spark aes_decrypt() due to:
      - Global Interpreter Lock (GIL) limiting parallelism
      - Serialization overhead (JVM ↔ Python)
      - Python object allocation on every row

    Maintained for backward compatibility and testing only.
    """
    def __init__(
        self,
        config: PipelineConfig,
        enable_logging: bool = True,
    ):
        """
        Initialize the Python UDF-based decryption transformer.

        ⚠️ DEPRECATED: Consider using NativeDecryptionTransformer instead
        for 10-30x better performance on large datasets.

        Args:
            config: Pipeline configuration with encryption key and column list
            enable_logging: Whether to log decryption operations
        """
        self.config = config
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
