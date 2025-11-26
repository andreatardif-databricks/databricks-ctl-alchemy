"""
Base loader abstract class
"""
from abc import ABC, abstractmethod
from reader.base_reader import BaseReader
from transformer.base_transformer import BaseTransformer
from config.pipeline_config import PipelineConfig


class BaseLoader(ABC):
    """Abstract base class for data loaders"""
    
    @abstractmethod
    def __init__(self, config: PipelineConfig):
        """
        Initialize loader with configuration
        
        Args:
            config: PipelineConfig object containing load settings
        """
        pass
    
    @abstractmethod
    def build_and_register(self, reader: BaseReader, transformer: BaseTransformer):
        """
        Build and register streaming tables using reader and optional transformer
        
        Args:
            reader: Reader instance to get data
            transformer: Optional transformer to apply
        """
        pass
