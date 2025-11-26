"""
Factory for creating config builder instances
"""
from config.base_interpreter import BaseConfigBuilder
from config.interpreters.default_interpreter import YAMLConfigBuilder


def create_config_builder(config: dict) -> BaseConfigBuilder:
    """
    Create a config builder based on configuration
    
    Args:
        config: Configuration dict that may contain builder type
        
    Returns:
        Instance of BaseConfigBuilder subclass
    """
    builder_type = config.get('interpreter', 'default')
    
    # Map builder types to classes
    builder_map = {
        'default': YAMLConfigBuilder,
    }
    
    if builder_type not in builder_map:
        raise ValueError(f"Config builder type '{builder_type}' not found")
    
    builder_class = builder_map[builder_type]
    return builder_class()
