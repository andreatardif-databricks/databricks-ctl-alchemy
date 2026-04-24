"""
Unit tests for reader_factory.create_reader()

Coverage:
  P0 – correct class returned per reader type, unknown type raises ValueError
  P1 – case insensitivity, returned instance is a BaseReader subclass
"""

import pytest

from pipeline_framework.config.pipeline_config import PipelineConfig
from pipeline_framework.reader.base_reader import BaseReader
from pipeline_framework.reader.reader_factory import create_reader
from pipeline_framework.reader.readers.json_cloudfiles_reader import (
    JSONCloudFilesReader,
)
from pipeline_framework.reader.readers.streaming_table_reader import (
    StreamingTableReader,
)


@pytest.fixture()
def _config():
    """Minimal config; reader field set per test."""
    return PipelineConfig(table="test_table", loader="append")


# ── P0: routing ───────────────────────────────────────────────────────────────


class TestCreateReaderRouting:
    def test_json_returns_json_cloudfiles_reader(self, _config):
        _config.reader = "json"
        reader = create_reader(_config)
        assert isinstance(reader, JSONCloudFilesReader)

    def test_streaming_table_returns_streaming_table_reader(self, _config):
        _config.reader = "streaming_table"
        reader = create_reader(_config)
        assert isinstance(reader, StreamingTableReader)

    def test_unknown_reader_raises_value_error(self, _config):
        _config.reader = "kafka"
        with pytest.raises(ValueError, match="not found"):
            create_reader(_config)

    def test_empty_reader_raises_value_error(self, _config):
        _config.reader = "totally_unknown"
        with pytest.raises(ValueError):
            create_reader(_config)


# ── P0: returned objects are BaseReader subclasses ────────────────────────────


class TestCreateReaderBaseClass:
    def test_json_reader_is_base_reader(self, _config):
        _config.reader = "json"
        assert isinstance(create_reader(_config), BaseReader)

    def test_streaming_table_reader_is_base_reader(self, _config):
        _config.reader = "streaming_table"
        assert isinstance(create_reader(_config), BaseReader)


# ── P0: reader stores config reference ───────────────────────────────────────


class TestCreateReaderConfig:
    def test_json_reader_config_reference(self, _config):
        _config.reader = "json"
        reader = create_reader(_config)
        assert reader.config is _config

    def test_streaming_table_reader_config_reference(self, _config):
        _config.reader = "streaming_table"
        reader = create_reader(_config)
        assert reader.config is _config


# ── P1: case insensitivity ────────────────────────────────────────────────────


class TestCreateReaderCaseInsensitive:
    @pytest.mark.parametrize("reader_type", ["JSON", "Json", "jSoN"])
    def test_json_case_variants(self, _config, reader_type):
        _config.reader = reader_type
        assert isinstance(create_reader(_config), JSONCloudFilesReader)

    @pytest.mark.parametrize("reader_type", ["Streaming_Table", "STREAMING_TABLE"])
    def test_streaming_table_case_variants(self, _config, reader_type):
        _config.reader = reader_type
        assert isinstance(create_reader(_config), StreamingTableReader)
