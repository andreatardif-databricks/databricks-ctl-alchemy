"""Typecasting Transformer - casts specified columns to target data types"""

from pyspark.sql import DataFrame
from pyspark.sql.functions import expr

from transformers import BaseTransformer


class TypeCastTransformer(BaseTransformer):
    """Transformer that casts specified columns to target data types."""

    def __init__(self, config=None):
        self.config = config
        self.type_cast_config = config.type_cast_config if config else {}

    def _transform(self, df: DataFrame) -> DataFrame:
        if not self.type_cast_config:
            return df

        result_df = df
        for column_name, target_type in self.type_cast_config.items():
            if column_name not in df.columns:
                continue
            result_df = result_df.withColumn(
                column_name,
                expr(f"try_cast(`{column_name}` as {target_type})"),
            )
        return result_df
