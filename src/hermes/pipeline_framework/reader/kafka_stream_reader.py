"""
KafkaStreamReader - Reads streaming data from Kafka topics.
"""

from typing import Any


class KafkaStreamReader:
    """Reader for Kafka stream sources."""
    
    def __init__(self, config: Any):
        """
        Initialize Kafka stream reader.
        
        Args:
            config: Configuration object with kafka_spec
            
        Raises:
            ValueError: If kafka_spec is None
        """
        if not hasattr(config, "kafka_spec") or config.kafka_spec is None:
            raise ValueError("KafkaSpec is required for KafkaStreamReader")
        
        self.kafka_spec = config.kafka_spec
        self.config = config
    
    def read(self, config: Any):
        """
        Read from Kafka stream.
        
        Args:
            config: Configuration object with spark session
        
        Returns:
            DataFrame from Kafka read with transformed columns
        """
        spec = self.kafka_spec
        
        stream = config.spark.readStream.format("kafka")
        stream = stream.option("kafka.bootstrap.servers", ",".join(spec.bootstrap_servers))
        stream = stream.option("subscribe", spec.topic)
        stream = stream.option("startingOffsets", spec.auto_offset_reset)
        
        # Add security options if needed
        if spec.security_protocol != "PLAINTEXT":
            stream = stream.option("kafka.security.protocol", spec.security_protocol)
            if spec.sasl_mechanism:
                stream = stream.option("kafka.sasl.mechanism", spec.sasl_mechanism)
            if spec.sasl_username and spec.sasl_password:
                jaas_config = (
                    f'org.apache.kafka.common.security.plain.PlainLoginModule required '
                    f'username="{spec.sasl_username}" password="{spec.sasl_password}";'
                )
                stream = stream.option("kafka.sasl.jaas.config", jaas_config)
        
        df = stream.load()
        
        # Select correct output columns
        return df.selectExpr(
            "CAST(key AS STRING) AS key",
            "CAST(value AS STRING) AS value",
            "topic",
            "partition",
            "offset AS kafka_offset",
            "timestamp AS enqueue_time",
        )
