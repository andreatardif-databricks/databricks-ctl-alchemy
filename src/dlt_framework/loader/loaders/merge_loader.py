"""
Merge loader using DLT streaming table and CDC flow
"""
from loader.base_loader import BaseLoader
from loader.loaderutil import DLTLoader
from config.pipeline_config import PipelineConfig


class MergeLoader(BaseLoader):
    """Loader that uses DLT create_streaming_table and apply_changes for CDC"""
    
    def __init__(self, config: PipelineConfig):
        """
        Initialize merge loader
        
        Args:
            config: PipelineConfig object containing table settings
        """
        self.config = config
        
    def load(self, reader, transformer):
        """
        Load data using DLT streaming table
        
        Args:
            reader: Reader instance to get data
            transformer: Optional transformer to apply
        """
        DLTLoader.create_streaming_table(self.config)
        # TODO: implement apply_changes for CDC
