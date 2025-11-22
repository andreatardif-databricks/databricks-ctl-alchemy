"""
Factory for creating interpreter instances
"""
from config.base_interpreter import BaseInterpreter
from config.interpreters.default_interpreter import DefaultInterpreter


def create_interpreter(config: dict) -> BaseInterpreter:
    """
    Create an interpreter based on configuration
    
    Args:
        config: Configuration dict that may contain interpreter type
        
    Returns:
        Instance of BaseInterpreter subclass
    """
    interpreter_type = config.get('interpreter', 'default')
    
    # Map interpreter types to classes
    interpreter_map = {
        'default': DefaultInterpreter,
    }
    
    if interpreter_type not in interpreter_map:
        raise ValueError(f"Interpreter type '{interpreter_type}' not found")
    
    interpreter_class = interpreter_map[interpreter_type]
    return interpreter_class()
