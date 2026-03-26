"""
Transformer registry, base class, and pipeline chain.

Usage:
    from transformers import create_transformer_pipeline, BaseTransformer
"""

from abc import ABC, abstractmethod
from collections.abc import Callable

from pyspark.sql import DataFrame


class BaseTransformer(ABC):
    """Abstract base class for data transformers"""

    @abstractmethod
    def _transform(self, df: DataFrame) -> DataFrame:
        pass

    def transform(self) -> Callable[[DataFrame], DataFrame]:
        return lambda df: self._transform(df)


class TransformerPipeline(BaseTransformer):
    """Chains multiple transformers together for sequential processing"""

    def __init__(self):
        self.transformers = []

    def add_transformer(self, transformer: BaseTransformer):
        self.transformers.append(transformer)

    def _transform(self, df: DataFrame) -> DataFrame:
        for transformer in self.transformers:
            df = transformer.transform()(df)
        return df


def create_transformer_pipeline(
    transformer_list: list[str], config
) -> BaseTransformer | None:
    """Create transformer pipeline from list of transformer names."""
    if not transformer_list:
        return None

    from transformers.batch_privateai_scrubber_transformer import (
        BatchPrivateAIScrubberTransformer,
    )
    from transformers.decryption_transformer import DecryptionTransformer
    from transformers.field_redaction_transformer import FieldRedactionTransformer
    from transformers.load_timestamp_transformer import LoadTimestampTransformer
    from transformers.lowercase_columns_transformer import LowercaseColumnsTransformer
    from transformers.trim_phone_transformer import TrimPhoneTransformer
    from transformers.type_cast_transformer import TypeCastTransformer
    from transformers.vrd_transformer import VRDTransformer

    transformer_map = {
        "load_timestamp": LoadTimestampTransformer,
        "type_cast": TypeCastTransformer,
        "vrd_filter": VRDTransformer,
        "redaction": FieldRedactionTransformer,
        "phone_trim": TrimPhoneTransformer,
        "batch_privateai_scrubber": BatchPrivateAIScrubberTransformer,
        "decryption": DecryptionTransformer,
        "lowercase_columns": LowercaseColumnsTransformer,
    }

    transformers = []
    for name in transformer_list:
        if name not in transformer_map:
            raise ValueError(f"Unknown transformer: '{name}'")
        transformers.append(transformer_map[name](config))

    if len(transformers) == 1:
        return transformers[0]

    pipeline = TransformerPipeline()
    for t in transformers:
        pipeline.add_transformer(t)
    return pipeline
