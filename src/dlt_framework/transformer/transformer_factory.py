"""
Factory for creating transformer instances
"""
from transformer.base_transformer import BaseTransformer
from transformer.transformerrunner import TransformerRunner
from transformer.transformers.time_append_transformer import TimeAppendTransformer
from config.pipeline_config import PipelineConfig
from typing import List, Union


def create_transformers(transformer_list: List[str], config: PipelineConfig) -> Union[BaseTransformer, None]:
    """
    Create transformer instances based on list of transformer names
    
    Args:
        transformer_list: List of transformer names (strings)
        config: PipelineConfig object
        
    Returns:
        Single BaseTransformer, TransformerRunner for multiple, or None if empty
    """
    if not transformer_list:
        return None
    
    transformers = []
    
    # Map transformer types to classes
    transformer_map = {
        "time_append": TimeAppendTransformer,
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
        # Multiple transformers - use TransformerRunner
        runner = TransformerRunner()
        for transformer in transformers:
            runner.add_transformer(transformer)
        return runner
