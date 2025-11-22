"""
TransformerRunner - executes a sequence of transformers
"""
from transformer.base_transformer import BaseTransformer
from pyspark.sql import DataFrame
from typing import List


class TransformerRunner(BaseTransformer):
    """Runner that executes a sequence of transformers"""

    def __init__(self):
        self.transformer_list: List[BaseTransformer] = []

    def add_transformer(self, transformer: BaseTransformer):
        """Add a transformer to the execution list"""
        self.transformer_list.append(transformer)

    def _transform(self, df: DataFrame) -> DataFrame:
        """Apply all transformers in sequence"""
        for transformer in self.transformer_list:
            df = transformer.transform()(df)
        return df