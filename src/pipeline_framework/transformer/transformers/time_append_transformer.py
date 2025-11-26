"""
Time append transformer - adds a dbx_load_ts timestamp column
"""
from transformer.base_transformer import BaseTransformer
from pyspark.sql import DataFrame
from pyspark.sql.functions import current_timestamp


class TimeAppendTransformer(BaseTransformer):
    """Transformer that adds a dbx_load_ts timestamp column"""

    def __init__(self, config=None):
        """
        Initialize time append transformer

        Args:
            config: Optional configuration (not used for this transformer)
        """
        self.config = config

    def _transform(self, df: DataFrame) -> DataFrame:
        """
        Add dbx_load_ts column with current timestamp

        Args:
            df: Input DataFrame

        Returns:
            DataFrame with dbx_load_ts column added
        """
        return df.withColumn("dbx_load_ts", current_timestamp())