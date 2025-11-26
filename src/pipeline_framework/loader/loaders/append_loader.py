"""
Append loader using streaming tables for append operations
"""
from loader.base_loader import BaseLoader
from loader.streaming_table_builder import StreamingTableBuilder
from config.pipeline_config import PipelineConfig


class AppendLoader(BaseLoader):
    """Loader that uses streaming tables for append operations"""
    
    def __init__(self, config: PipelineConfig):
        """
        Initialize append loader
        
        Args:
            config: PipelineConfig object containing table settings
        """
        self.config = config
        
    def build_and_register(self, reader, transformer):
        """
        Build and register streaming table with append flow
        
        Args:
            reader: Reader instance to get data
            transformer: Optional transformer to apply
        """
        # First register the streaming table
        StreamingTableBuilder.register_streaming_table(self.config)
        
        # Then build append flow to it
        StreamingTableBuilder.build_append_flow(self.config, reader, transformer)