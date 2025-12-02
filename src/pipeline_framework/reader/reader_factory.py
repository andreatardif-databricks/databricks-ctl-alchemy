"""
Factory for creating reader instances
"""
from reader.readers.kafka_topic_reader import KafkaStreamReader
from reader.base_reader import BaseReader
from reader.readers.json_cloudfiles_reader import JSONCloudFilesReader
from reader.readers.streaming_table_reader import StreamingTableReader
from config.pipeline_config import PipelineConfig


def create_reader(config: PipelineConfig) -> BaseReader:
    """
    Create a reader based on configuration
    
    Args:
        config: PipelineConfig object containing reader settings
        
    Returns:
        Instance of BaseReader subclass
    """
    reader_type = config.reader.lower()  # Case insensitive
    
    # Map reader types to classes
    reader_map = {
        'json': JSONCloudFilesReader,
        'streaming_table': StreamingTableReader,
        'kafka': KafkaStreamReader,
    }
    
    if reader_type not in reader_map:
        raise ValueError(f"Reader type '{reader_type}' not found")
    
    reader_class = reader_map[reader_type]
    return reader_class(config)
