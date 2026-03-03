"""
ReaderFactory - Factory for creating reader instances based on configuration.
"""

from typing import Any


def create_reader(config: Any):
    """
    Create a reader instance based on the config.reader type.
    
    Args:
        config: Configuration object with reader attribute
        
    Returns:
        Reader instance (JSONCloudFilesReader, KafkaStreamReader, or StreamingTableReader)
        
    Raises:
        ValueError: If reader type is unknown or empty
    """
    from hermes.pipeline_framework.reader.json_cloudfiles_reader import JSONCloudFilesReader
    from hermes.pipeline_framework.reader.kafka_stream_reader import KafkaStreamReader
    from hermes.pipeline_framework.reader.streaming_table_reader import StreamingTableReader
    
    reader_type = getattr(config, "reader", "").lower()
    
    if not reader_type:
        raise ValueError("Reader type cannot be empty")
    
    if reader_type == "json":
        return JSONCloudFilesReader(config)
    elif reader_type == "kafka":
        return KafkaStreamReader(config)
    elif reader_type == "streaming_table":
        return StreamingTableReader(config)
    else:
        raise ValueError(f"Unknown reader type: {config.reader}")
