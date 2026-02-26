"""
Spec classes for different reader types.
"""

from dataclasses import dataclass
from typing import Dict, Any, List, Optional


@dataclass
class JSONSpec:
    """Specification for JSON CloudFiles reader."""
    options: Dict[str, Any]
    
    @classmethod
    def from_config(cls, config: Dict[str, Any]) -> "JSONSpec":
        """Create JSONSpec from configuration dictionary."""
        json_config = config.get("json", {})
        return cls(options=json_config.get("options", {}))


@dataclass
class KafkaSpec:
    """Specification for Kafka stream reader."""
    topic: str
    bootstrap_servers: List[str]
    auto_offset_reset: str = "latest"
    security_protocol: str = "PLAINTEXT"
    sasl_mechanism: Optional[str] = None
    sasl_username: Optional[str] = None
    sasl_password: Optional[str] = None
    
    @classmethod
    def from_config(cls, config: Dict[str, Any]) -> "KafkaSpec":
        """
        Create KafkaSpec from configuration dictionary.
        
        Raises:
            KeyError: If required fields are missing
        """
        kafka_config = config.get("kafka", {})
        
        if "topic" not in kafka_config:
            raise KeyError("topic is required for Kafka specification")
        
        return cls(
            topic=kafka_config["topic"],
            bootstrap_servers=kafka_config.get("bootstrap_servers", []),
            auto_offset_reset=kafka_config.get("auto_offset_reset", "latest"),
            security_protocol=kafka_config.get("security_protocol", "PLAINTEXT"),
            sasl_mechanism=kafka_config.get("sasl_mechanism"),
            sasl_username=kafka_config.get("sasl_username"),
            sasl_password=kafka_config.get("sasl_password"),
        )
