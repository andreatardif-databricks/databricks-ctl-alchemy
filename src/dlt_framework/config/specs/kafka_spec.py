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