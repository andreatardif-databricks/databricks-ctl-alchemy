"""
Factory for creating loader instances
"""
from loader.base_loader import BaseLoader
from loader.loaders.merge_loader import MergeLoader
from loader.loaders.append_loader import AppendLoader
from config.pipeline_config import PipelineConfig


def create_pipeline_loader(config: PipelineConfig) -> BaseLoader:
    """
    Create a pipeline loader based on configuration
    
    Args:
        config: PipelineConfig object containing loader type
        
    Returns:
        Instance of BaseLoader subclass
    """
    loader_type = config.loader
    
    # Map loader types to classes
    loader_map = {
        'merge': MergeLoader,
        'dlt_merge': MergeLoader,
        'streaming': MergeLoader,
        'cdc': MergeLoader,
        'append': AppendLoader,
        'dlt_append': AppendLoader
    }
    
    if loader_type not in loader_map:
        raise ValueError(f"Loader type '{loader_type}' not found")
    
    loader_class = loader_map[loader_type]
    return loader_class(config)
