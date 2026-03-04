"""Transformer that renames all DataFrame columns to lower-case.

Used to normalize incoming source schemas (e.g. Salesforce) so downstream
transformers and rules can rely on lower-cased column names.
"""

import logging

from config.pipeline_config import PipelineConfig
from pyspark.sql import DataFrame
from transformer.base_transformer import BaseTransformer

logger = logging.getLogger(__name__)


class LowercaseColumnsTransformer(BaseTransformer):
    """Rename all top-level DataFrame column names to lower-case."""

    def __init__(self, config: PipelineConfig, enable_logging: bool = True):
        self.config = config
        self.enable_logging = enable_logging

    def _transform(self, df: DataFrame) -> DataFrame:
        if self.enable_logging:
            logger.info(
                "Applying LowercaseColumnsTransformer for table %s", self.config.table
            )

        # Rename each column to its lower-case equivalent (in-place rename).
        # If a lower-case version already exists, the final rename will overwrite it.
        for c in df.columns:
            lower = c.lower()
            if lower != c:
                df = df.withColumnRenamed(c, lower)
        return df
