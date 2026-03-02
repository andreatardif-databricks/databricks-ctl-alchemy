"""
Unit tests for ReaderFactory.
"""

import pytest
from unittest.mock import Mock

from hermes.pipeline_framework.reader.reader_factory import create_reader
from hermes.pipeline_framework.reader.json_cloudfiles_reader import JSONCloudFilesReader
from hermes.pipeline_framework.reader.kafka_stream_reader import KafkaStreamReader
from hermes.pipeline_framework.reader.streaming_table_reader import StreamingTableReader


def test_create_reader_json_returns_json_cloudfiles_reader():
    """Test that create_reader with 'json' returns JSONCloudFilesReader."""
    config = Mock()
    config.reader = "json"
    config.source_path = "s3://bucket/path"
    config.json_spec = None
    
    reader = create_reader(config)
    
    assert isinstance(reader, JSONCloudFilesReader)


def test_create_reader_streaming_table_returns_streaming_table_reader():
    """Test that create_reader with 'streaming_table' returns StreamingTableReader."""
    config = Mock()
    config.reader = "streaming_table"
    config.source_path = "catalog.schema.table"
    config.read_change_feed = False
    
    reader = create_reader(config)
    
    assert isinstance(reader, StreamingTableReader)


def test_create_reader_kafka_returns_kafka_stream_reader():
    """Test that create_reader with 'kafka' returns KafkaStreamReader."""
    config = Mock()
    config.reader = "kafka"
    config.kafka_spec = Mock()
    
    reader = create_reader(config)
    
    assert isinstance(reader, KafkaStreamReader)


def test_create_reader_json_uppercase_case_insensitive():
    """Test that create_reader handles uppercase reader type (case-insensitive)."""
    config = Mock()
    config.reader = "JSON"
    config.source_path = "s3://bucket/path"
    config.json_spec = None
    
    reader = create_reader(config)
    
    assert isinstance(reader, JSONCloudFilesReader)


def test_create_reader_unknown_type_raises_value_error():
    """Test that create_reader raises ValueError for unknown reader type."""
    config = Mock()
    config.reader = "unknown_reader_type"
    
    with pytest.raises(ValueError, match="Unknown reader type"):
        create_reader(config)


def test_create_reader_empty_reader_string_raises_value_error():
    """Test that create_reader raises ValueError when reader is empty."""
    config = Mock()
    config.reader = ""
    
    with pytest.raises(ValueError, match="Reader type cannot be empty"):
        create_reader(config)
