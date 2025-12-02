"""
Factory for creating transformer instances
"""
from transformer.transformers.type_cast_transfromer import TypeCastTransformer

from config.pipeline_config import PipelineConfig
from transformer.base_transformer import BaseTransformer
from transformer.transformer_pipeline import TransformerPipeline
from transformer.transformers.time_append_transformer import TimeAppendTransformer
from transformer.transformers.vrd_transformer import VRDTransformer


def create_transformer_pipeline(
    transformer_list: list[str], config: PipelineConfig
) -> BaseTransformer | None:
    """
    Create transformer pipeline from list of transformer names

    Args:
        transformer_list: List of transformer names (strings)
        config: PipelineConfig object

    Returns:
        Single BaseTransformer, TransformerPipeline for multiple, or None if empty
    """
    if not transformer_list:
        return None

    transformers = []

    # Map transformer types to classes
    transformer_map = {
        "time_append": TimeAppendTransformer,
        "type_cast": TypeCastTransformer,
        "vrd_filter": VRDTransformer,
    }

    for transformer_name in transformer_list:
        transformer_type = transformer_name
        if transformer_type in transformer_map:
            transformer_class = transformer_map[transformer_type]
            transformers.append(transformer_class(config))
        else:
            raise ValueError(f"Transformer type '{transformer_type}' not found")

    if not transformers:
        return None
    elif len(transformers) == 1:
        return transformers[0]
    else:
        # Multiple transformers - use TransformerPipeline
        pipeline = TransformerPipeline()
        for transformer in transformers:
            pipeline.add_transformer(transformer)
        return pipeline
