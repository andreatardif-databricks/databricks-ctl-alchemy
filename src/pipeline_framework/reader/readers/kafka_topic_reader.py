"""
Kafka Cloud Stream Reader for streaming data from Kafka topics
"""

from config.pipeline_config import PipelineConfig
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import lit
from reader.base_reader import BaseReader


class KafkaStreamReader(BaseReader):
    """Reader for Kafka using Spark Structured Streaming"""

    def __init__(self, config: PipelineConfig):
        """
        Initialize Kafka reader

        Args:
            config: PipelineConfig object containing Kafka settings
        """
        self.config = config
        self.kafka_spec = config.kafka_spec
        if not self.kafka_spec:
            raise ValueError("KafkaSpec is required for Kafka reader")

    def read(self) -> DataFrame:
        """
        Read streaming data from Kafka using Spark Structured Streaming

        Returns:
            Streaming DataFrame
        """
        spark = SparkSession.builder.getOrCreate()

        # Build the streaming reader for Kafka
        reader = (
            spark.readStream.format("kafka")
            .option(
                "kafka.bootstrap.servers", ",".join(self.kafka_spec.bootstrap_servers)
            )
            .option("subscribe", self.kafka_spec.topic)
            .option("startingOffsets", self.kafka_spec.auto_offset_reset)
        )

        # Security options if provided
        if self.kafka_spec.security_protocol != "PLAINTEXT":
            reader = reader.option(
                "kafka.security.protocol", self.kafka_spec.security_protocol
            )
            if self.kafka_spec.sasl_mechanism:
                reader = reader.option(
                    "kafka.sasl.mechanism", self.kafka_spec.sasl_mechanism
                )
            if self.kafka_spec.sasl_username and self.kafka_spec.sasl_password:
                jaas_config = (
                    f"kafkashaded.org.apache.kafka.common.security.scram.ScramLoginModule required "
                    f"username='{self.kafka_spec.sasl_username}' password='{self.kafka_spec.sasl_password}';"
                )
                reader = reader.option("kafka.sasl.jaas.config", jaas_config)

        reader = reader.option("kafka.ssl.endpoint.identification.algorithm", "HTTPS")

        # Load the data
        df = reader.load()

        # Select and cast key/value as STRING
        df = df.selectExpr(
            "CAST(key AS STRING) AS key",
            "CAST(value AS STRING) AS value",
            "topic",
            "partition",
            "offset",
            "timestamp AS enqueue_time",
        )

        df = df.withColumn(
            "error_details",
            lit(None).cast(
                "array<struct<error_code:string, transformer:string, field:string, error_message:string, exception:string, timestamp:string>>"
            ),
        )

        return df
