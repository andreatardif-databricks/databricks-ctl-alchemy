"""
Transformer Pipeline - chains multiple transformers in sequence
"""
from typing import Callable
from pyspark.sql import DataFrame
from transformer.base_transformer import BaseTransformer


class TransformerPipeline(BaseTransformer):
    """
    Chains multiple transformers together for sequential data processing
    """
    
    def __init__(self):
        self.transformers = []
    
    def add_transformer(self, transformer: BaseTransformer):
        """Add a transformer to the pipeline"""
        self.transformers.append(transformer)
    
    def _transform(self ,df: DataFrame) -> DataFrame:
        """Return a composite transformation function"""
        for transformer in self.transformers:
            df = transformer.transform()(df)
        return df
        
