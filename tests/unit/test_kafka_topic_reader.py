import importlib
import os
import sys

# Add src to sys.path globally for all tests
project_root = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
src_path = os.path.join(project_root, "src")
sys.path.insert(0, src_path)

# Alias pipeline_framework.reader as reader globally
pipeline_reader = importlib.import_module("pipeline_framework.reader")
sys.modules["reader"] = pipeline_reader
pipeline_config = importlib.import_module("pipeline_framework.config")
sys.modules["config"] = pipeline_config


from unittest.mock import MagicMock, patch

import pytest
from pyspark.sql import DataFrame

from pipeline_framework.config.pipeline_config import PipelineConfig
from pipeline_framework.config.specs.kafka_spec import KafkaSpec
from pipeline_framework.reader.readers.kafka_topic_reader import KafkaStreamReader


@pytest.fixture
def kafka_spec():
    return KafkaSpec(
        bootstrap_servers=["localhost:9092"],
        topic="test-topic",
        group_id="test-group",
        auto_offset_reset="earliest",
        security_protocol="SASL_SSL",
        sasl_mechanism="SCRAM-SHA-256",
        sasl_username="user",
        sasl_password="pass",
    )


@pytest.fixture
def pipeline_config(kafka_spec):
    return PipelineConfig(
        catalog="test_catalog",
        schema="test_schema",
        table="test_table",
        reader="kafka",
        source_path="",
        otherproperties={"kafka": {}},
        kafka_spec=kafka_spec,
        json_spec=None,
        transformers=[],
        primary_keys=[],
        sequence_by=[],
        metadata={},
        spark=None,
    )


@patch("pipeline_framework.reader.readers.kafka_topic_reader.SparkSession")
def test_kafka_reader_initialization(mock_spark, pipeline_config):
    # Mock SparkSession
    mock_spark.builder.getOrCreate.return_value = MagicMock()

    reader = KafkaStreamReader(pipeline_config)
    assert reader.kafka_spec.topic == "test-topic"


@patch("pipeline_framework.reader.readers.kafka_topic_reader.SparkSession")
def test_kafka_reader_read(mock_spark, pipeline_config):
    # Mock SparkSession and DataFrame

    mock_spark_instance = MagicMock()
    mock_reader = MagicMock()
    mock_df = MagicMock(spec=DataFrame)

    # Fix chain: .option() returns same mock_reader
    mock_reader.option.return_value = mock_reader
    mock_reader.load.return_value.selectExpr.return_value = mock_df

    mock_spark_instance.readStream.format.return_value = mock_reader
    mock_spark.builder.getOrCreate.return_value = mock_spark_instance

    reader = KafkaStreamReader(pipeline_config)
    df = reader.read()

    assert df is mock_df

    # Validate Kafka options applied
    mock_reader.option.assert_any_call("kafka.bootstrap.servers", "localhost:9092")
    mock_reader.option.assert_any_call("subscribe", "test-topic")
    mock_reader.option.assert_any_call("startingOffsets", "earliest")
    mock_reader.option.assert_any_call("kafka.security.protocol", "SASL_SSL")
    mock_reader.option.assert_any_call("kafka.sasl.mechanism", "SCRAM-SHA-256")
    mock_reader.option.assert_any_call(
        "kafka.ssl.endpoint.identification.algorithm", "HTTPS"
    )

    # Validate JAAS config applied
    jaas_config = (
        "kafkashaded.org.apache.kafka.common.security.scram.ScramLoginModule required "
        "username='user' password='pass';"
    )
    mock_reader.option.assert_any_call("kafka.sasl.jaas.config", jaas_config)

    # Validate load() called
    mock_reader.load.assert_called_once()


def test_kafka_reader_without_spec():
    # Missing kafka_spec should raise ValueError
    config = PipelineConfig(
        catalog="",
        schema="",
        table="",
        reader="kafka",
        source_path="",
        otherproperties={},
        kafka_spec=None,
        json_spec=None,
        transformers=[],
        primary_keys=[],
        sequence_by=[],
        metadata={},
        spark=None,
    )
    with pytest.raises(ValueError, match="KafkaSpec is required for Kafka reader"):
        KafkaStreamReader(config)
