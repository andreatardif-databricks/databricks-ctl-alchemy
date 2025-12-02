"""
Typecasting Transformer - casts a specified column to a target data type
"""
from transformer.base_transformer import BaseTransformer
from pyspark.sql import DataFrame
from pyspark.sql.functions import to_timestamp,col, coalesce, current_timestamp



class TypeCastTransformer(BaseTransformer):
    """Transformer that casts a specified column to a target data type."""

    def __init__(self, config=None):
        """
        Initialize the TypeCastTransformer.

        """
        self.config=config

    def _transform(self, df: DataFrame) -> DataFrame:
        """
        Casts the specified column to the target data type.

        Returns:
            DataFrame with the specified column type-casted.
        """
        format_string="yyyy-MM-dd HH:mm:ss"

        return df.withColumn(
            'enqueue_time', 
            
            coalesce(
                to_timestamp(col("enqueue_time"), "yyyy-MM-dd'T'HH:mm:ss.SSSXXX"),
                to_timestamp(col("enqueue_time"), "yyyy-MM-dd'T'HH:mm:ssXXX"),
                to_timestamp(col("enqueue_time"), "yyyy-MM-dd HH:mm:ss"),
                to_timestamp(col("enqueue_time"), "yyyy-MM-dd"),
                current_timestamp()

            )
 
        )