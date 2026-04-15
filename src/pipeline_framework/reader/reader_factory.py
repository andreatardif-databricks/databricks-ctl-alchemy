"""
Factory for creating reader instances
"""

from config.pipeline_config import PipelineConfig
from reader.base_reader import BaseReader
from reader.readers.json_cloudfiles_reader import JSONCloudFilesReader
from reader.readers.parquet_cloudfiles_reader import ParquetCloudFilesReader
from reader.readers.streaming_table_reader import StreamingTableReader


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
        "json": JSONCloudFilesReader,
        "parquet": ParquetCloudFilesReader,
        "streaming_table": StreamingTableReader,
    }

    if reader_type not in reader_map:
        raise ValueError(f"Reader type '{reader_type}' not found")

    reader_class = reader_map[reader_type]
    return reader_class(config)
