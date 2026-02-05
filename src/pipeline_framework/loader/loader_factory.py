"""
Factory for creating loader instances
"""

from config.pipeline_config import PipelineConfig
from loader.base_loader import BaseLoader
from loader.loaders.append_loader import AppendLoader

# from loader.loaders.batch_append_loader import BatchAppendLoader
from loader.loaders.merge_loader import MergeLoader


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
        "merge": MergeLoader,
        "dlt_merge": MergeLoader,
        "streaming": MergeLoader,
        "cdc": MergeLoader,
        "append": AppendLoader,
        "dlt_append": AppendLoader,
        # "batch_append": BatchAppendLoader,
    }

    if loader_type not in loader_map:
        raise ValueError(f"Loader type '{loader_type}' not found")

    loader_class = loader_map[loader_type]
    return loader_class(config)
