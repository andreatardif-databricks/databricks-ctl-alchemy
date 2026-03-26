"""Transformer that renames all DataFrame columns to lower-case."""

import logging

from pyspark.sql import DataFrame

from transformers import BaseTransformer

logger = logging.getLogger(__name__)


class LowercaseColumnsTransformer(BaseTransformer):
    """Rename all top-level DataFrame column names to lower-case."""

    def __init__(self, config, enable_logging: bool = True):
        self.config = config
        self.enable_logging = enable_logging

    def _transform(self, df: DataFrame) -> DataFrame:
        if self.enable_logging:
            logger.info(
                "Applying LowercaseColumnsTransformer for table %s", self.config.table
            )
        for c in df.columns:
            lower = c.lower()
            if lower != c:
                df = df.withColumnRenamed(c, lower)
        return df
