"""
Kafka source specification
"""
from dataclasses import dataclass, field
from typing import List, Optional


@dataclass
class KafkaSpec:
    """Kafka source specification"""
    bootstrap_servers: List[str] = field(default_factory=lambda: ["localhost:9092"])
    topic: str = ""
    group_id: str = "dlt-consumer"
    auto_offset_reset: str = "earliest"
    enable_auto_commit: bool = False
    value_deserializer: str = "json"
    key_deserializer: Optional[str] = None
    security_protocol: str = "PLAINTEXT"
    sasl_mechanism: Optional[str] = None
    sasl_username: Optional[str] = None
    sasl_password: Optional[str] = None

    @classmethod
    def from_config(cls, otherproperties: dict) -> 'KafkaSpec':
        """
        Build KafkaSpec from otherproperties dict

        Args:
            otherproperties: The 'otherproperties' section from YAML

        Returns:
            KafkaSpec with validated Kafka settings

        Raises:
            KeyError: If required field 'topic' is missing

        Examples:
            >>> props = {'kafka': {'topic': 'my-topic', 'bootstrap_servers': ['localhost:9092']}}
            >>> spec = KafkaSpec.from_config(props)
            >>> spec.topic
            'my-topic'
        """
        kafka_config = otherproperties.get('kafka', {})

        # Validate required fields
        if 'topic' not in kafka_config:
            raise KeyError("'topic' is required for Kafka reader")

        return cls(
            bootstrap_servers=kafka_config.get('bootstrap_servers', ["localhost:9092"]),
            topic=kafka_config['topic'],
            group_id=kafka_config.get('group_id', 'dlt-consumer'),
            auto_offset_reset=kafka_config.get('auto_offset_reset', 'earliest'),
            enable_auto_commit=kafka_config.get('enable_auto_commit', False),
            value_deserializer=kafka_config.get('value_deserializer', 'json'),
            key_deserializer=kafka_config.get('key_deserializer'),
            security_protocol=kafka_config.get('security_protocol', 'PLAINTEXT'),
            sasl_mechanism=kafka_config.get('sasl_mechanism'),
            sasl_username=kafka_config.get('sasl_username'),
            sasl_password=kafka_config.get('sasl_password')
        )