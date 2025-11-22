"""
Default interpreter implementation
"""
from config.base_interpreter import BaseInterpreter
from config.pipeline_config import PipelineConfig


class DefaultInterpreter(BaseInterpreter):
    """Default interpreter that creates PipelineConfig from raw config"""
    
    def interpret(self, config: dict) -> PipelineConfig:
        """
        Interpret configuration - create PipelineConfig object
        
        Args:
            config: Raw configuration dict
            
        Returns:
            PipelineConfig object with structured configuration
        """
        return PipelineConfig.from_dict(config)
