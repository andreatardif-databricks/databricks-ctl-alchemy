"""Load timestamp transformer - adds a load_ts timestamp column"""

from pyspark.sql import DataFrame
from pyspark.sql.functions import current_timestamp

from transformers import BaseTransformer


class LoadTimestampTransformer(BaseTransformer):
    """Transformer that adds a load_ts timestamp column"""

    def __init__(self, config=None):
        self.config = config

    def _transform(self, df: DataFrame) -> DataFrame:
        return df.withColumn("load_ts", current_timestamp())
