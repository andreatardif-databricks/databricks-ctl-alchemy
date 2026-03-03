"""
Unit tests for StreamingTableReader.
"""

import pytest
from unittest.mock import Mock, MagicMock
from pyspark.sql.types import ArrayType, StructType, StructField, StringType

from hermes.pipeline_framework.reader.streaming_table_reader import StreamingTableReader


def test_streaming_table_reader_standard_read_calls_readstream_table():
    """Test that standard read (not CDF) calls readStream.table()."""
    config = Mock()
    config.source_path = "catalog.schema.my_table"
    config.read_change_feed = False
    
    # Mock Spark readStream.table()
    mock_df = MagicMock()
    mock_with_column = MagicMock(return_value=mock_df)
    mock_table_df = MagicMock(withColumn=mock_with_column)
    mock_table_method = MagicMock(return_value=mock_table_df)
    mock_read_stream = MagicMock(table=mock_table_method)
    config.spark = Mock(readStream=mock_read_stream)
    
    reader = StreamingTableReader(config)
    result = reader.read(config)
    
    # Verify readStream.table() was called with source_path
    mock_read_stream.table.assert_called_once_with("catalog.schema.my_table")


def test_streaming_table_reader_cdf_read_uses_delta_format():
    """Test that CDF read uses format('delta').option('readChangeFeed', 'true')."""
    config = Mock()
    config.source_path = "catalog.schema.cdc_table"
    config.read_change_feed = True
    
    # Mock Spark readStream with format/option/load chain
    mock_df = MagicMock()
    mock_with_column = MagicMock(return_value=mock_df)
    mock_load_df = MagicMock(withColumn=mock_with_column)
    mock_load = MagicMock(return_value=mock_load_df)
    mock_option = MagicMock(return_value=MagicMock(load=mock_load))
    mock_format = MagicMock(return_value=MagicMock(option=mock_option))
    mock_read_stream = MagicMock(format=mock_format)
    config.spark = Mock(readStream=mock_read_stream)
    
    reader = StreamingTableReader(config)
    result = reader.read(config)
    
    # Verify format("delta") was called
    mock_read_stream.format.assert_called_once_with("delta")
    
    # Verify option("readChangeFeed", "true") was called
    mock_option.assert_called_once_with("readChangeFeed", "true")
    
    # Verify load was called with source_path
    mock_load.assert_called_once_with("catalog.schema.cdc_table")


def test_streaming_table_reader_adds_error_details_column():
    """Test that read() adds error_details column to the DataFrame."""
    config = Mock()
    config.source_path = "my_table"
    config.read_change_feed = False
    
    # Mock Spark readStream and withColumn
    mock_with_column_calls = []
    
    def mock_with_column_fn(col_name, col_expr):
        mock_with_column_calls.append((col_name, col_expr))
        return MagicMock()
    
    mock_df = MagicMock(withColumn=mock_with_column_fn)
    mock_table_method = MagicMock(return_value=mock_df)
    mock_read_stream = MagicMock(table=mock_table_method)
    config.spark = Mock(readStream=mock_read_stream)
    
    reader = StreamingTableReader(config)
    result = reader.read(config)
    
    # Verify withColumn was called with "error_details"
    assert len(mock_with_column_calls) == 1
    assert mock_with_column_calls[0][0] == "error_details"


def test_streaming_table_reader_error_details_schema_is_array_of_structs():
    """Test that get_error_details_schema() returns ArrayType of StructType with correct fields."""
    config = Mock()
    config.source_path = "test_table"
    config.read_change_feed = False
    
    reader = StreamingTableReader(config)
    schema = reader.get_error_details_schema()
    
    # Verify it's an ArrayType
    assert isinstance(schema, ArrayType)
    
    # Verify the element type is a StructType
    assert isinstance(schema.elementType, StructType)
    
    # Verify it has 6 fields
    fields = schema.elementType.fields
    assert len(fields) == 6
    
    # Verify field names
    field_names = [f.name for f in fields]
    assert "error_code" in field_names
    assert "transformer" in field_names
    assert "field" in field_names
    assert "error_message" in field_names
    assert "exception" in field_names
    assert "timestamp" in field_names
    
    # Verify all fields are StringType and nullable
    for field in fields:
        assert isinstance(field.dataType, StringType)
        assert field.nullable is True
