"""
Append loader using DLT table for append operations
"""
from loader.base_loader import BaseLoader
from loader.loaderutil import DLTLoader
from config.pipeline_config import PipelineConfig


class AppendLoader(BaseLoader):
    """Loader that uses DLT table for append operations"""
    
    def __init__(self, config: PipelineConfig):
        """
        Initialize append loader
        
        Args:
            config: PipelineConfig object containing table settings
        """
        self.config = config
        
    def load(self, reader, transformer):
        """
        Load data using DLT streaming table and append
        
        Args:
            reader: Reader instance to get data
            transformer: Optional transformer to apply
        """
        # First create the streaming table
        DLTLoader.create_streaming_table(self.config)
        
        # Then append data to it
        DLTLoader.create_append(self.config, reader, transformer)