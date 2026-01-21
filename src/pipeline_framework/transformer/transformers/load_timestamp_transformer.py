"""
Load timestamp transformer - adds a load_ts timestamp column
"""

from pyspark.sql import DataFrame
from pyspark.sql.functions import current_timestamp
from transformer.base_transformer import BaseTransformer


class LoadTimestampTransformer(BaseTransformer):
    """Transformer that adds a load_ts timestamp column"""

    def __init__(self, config=None, transformer_config: dict = None):
        """
        Initialize load timestamp transformer

        Args:
            config: Optional configuration (not used for this transformer)
        """
        self.config = config
        self.transformer_config = transformer_config

    def _transform(self, df: DataFrame) -> DataFrame:
        """
        Add load_ts column with current timestamp

        Args:
            df: Input DataFrame

        Returns:
            DataFrame with load_ts column added
        """
        return df.withColumn("load_ts", current_timestamp())
