"""
SpecFactory - Factory for creating reader specifications.
"""

from typing import Dict, Any, Optional
from .specs import JSONSpec, KafkaSpec


def create_spec(reader_type: str, config: Dict[str, Any]) -> Optional[Any]:
    """
    Create a reader specification based on reader type.
    
    Args:
        reader_type: Type of reader ("json", "kafka", "streaming_table")
        config: Configuration dictionary
        
    Returns:
        Spec object for the reader, or None if not applicable
        
    Raises:
        ValueError: If required configuration is missing for the reader type
    """
    reader_type_lower = reader_type.lower()
    
    if reader_type_lower == "json":
        return JSONSpec.from_config(config)
    elif reader_type_lower == "kafka":
        try:
            return KafkaSpec.from_config(config)
        except KeyError as e:
            raise ValueError(f"Missing required Kafka configuration: {e}")
    elif reader_type_lower == "streaming_table":
        return None
    else:
        return None
