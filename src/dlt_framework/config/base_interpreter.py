"""
Base config builder abstract class
"""
from abc import ABC, abstractmethod
from config.pipeline_config import PipelineConfig


class BaseConfigBuilder(ABC):
    """Abstract base class for configuration builders"""
    
    @abstractmethod
    def build_config(self, config: dict, spark=None) -> PipelineConfig:
        """
        Build and normalize pipeline configuration
        
        Args:
            config: Raw configuration dict from YAML
            spark: SparkSession instance
            
        Returns:
            Built PipelineConfig object with normalized structure
        """
        pass
