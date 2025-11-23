"""
Base interpreter abstract class
"""
from abc import ABC, abstractmethod
from config.pipeline_config import PipelineConfig


class BaseInterpreter(ABC):
    """Abstract base class for configuration interpreters"""
    
    @abstractmethod
    def interpret(self, config: dict, spark=None) -> PipelineConfig:
        """
        Interpret and normalize configuration
        
        Args:
            config: Raw configuration dict from YAML
            spark: SparkSession instance
            
        Returns:
            Interpreted PipelineConfig object with normalized structure
        """
        pass
