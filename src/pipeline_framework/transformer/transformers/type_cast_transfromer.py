"""
Typecasting Transformer - casts specified columns to target data types
"""

from pyspark.sql import DataFrame
from pyspark.sql.functions import col
from transformer.base_transformer import BaseTransformer


class TypeCastTransformer(BaseTransformer):
    """Transformer that casts specified columns to target data types."""

    def __init__(self, config=None, transformer_config: list = None):
        """
        Initialize the TypeCastTransformer.

        Args:
            config: PipelineConfig object with type_cast_config dict
                    Format: {column_name: target_type, ...}
                    Example: {'enqueue_time': 'timestamp', 'age': 'int'}
        """
        self.config = config
        self.type_cast_config = transformer_config

    def _transform(self, df: DataFrame) -> DataFrame:
        """
        Casts specified columns to their target data types.

        Returns:
            DataFrame with columns type-casted according to configuration.
        """
        if not self.type_cast_config:
            return df

        result_df = df

        for col_type_map in self.type_cast_config:
            for column_name, target_type in col_type_map.items():
                if column_name not in df.columns:
                    continue

                result_df = result_df.withColumn(
                    column_name, col(column_name).cast(target_type)
                )

        return result_df
