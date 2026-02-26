import importlib
import os
import sys

# Add src to sys.path globally for all tests
project_root = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
src_path = os.path.join(project_root, "src")
sys.path.insert(0, src_path)

pipeline_reader = importlib.import_module("pipeline_framework.reader")
sys.modules["reader"] = pipeline_reader
pipeline_config = importlib.import_module("pipeline_framework.config")
sys.modules["config"] = pipeline_config

from unittest.mock import MagicMock, patch

import pytest
from pyspark.sql import DataFrame

from pipeline_framework.config.pipeline_config import PipelineConfig
from pipeline_framework.reader.readers.json_cloudfiles_reader import (
    JSONCloudFilesReader,
)


@pytest.fixture
def pipeline_config():
    # Simulate PipelineConfig for JSON reader
    class JsonSpecMock:
        options = {"cloudFiles.maxFilesPerTrigger": "10"}

    return PipelineConfig(
        catalog="test_catalog",
        schema="test_schema",
        table="test_table",
        reader="json",
        source_path="s3://dummy-bucket/path",
        otherproperties={"json": {}},
        kafka_spec=None,
        json_spec=JsonSpecMock(),
        transformers=[],
        primary_keys=[],
        sequence_by=[],
        metadata={},
        spark=None,
        table_schema=None,  # Default: no explicit schema
    )


@patch("pipeline_framework.reader.readers.json_cloudfiles_reader.SparkSession")
def test_json_reader_initialization(mock_spark, pipeline_config):
    mock_spark.builder.getOrCreate.return_value = MagicMock()
    reader = JSONCloudFilesReader(pipeline_config)
    assert reader.source_path == "s3://dummy-bucket/path"
    assert "cloudFiles.maxFilesPerTrigger" in reader.options


# @patch("pipeline_framework.reader.readers.json_cloudfiles_reader.SparkSession")
# def test_json_reader_read_with_schema(mock_spark, pipeline_config):
#     # Add explicit schema to config
#     pipeline_config.table_schema = "dummy_schema"

#     mock_spark_instance = MagicMock()
#     mock_reader = MagicMock()
#     mock_df = MagicMock(spec=DataFrame)

#     # Chain fix: .option() returns same mock_reader
#     mock_reader.option.return_value = mock_reader
#     mock_reader.schema.return_value = mock_reader
#     mock_reader.load.return_value = mock_df

#     mock_spark_instance.readStream.format.return_value = mock_reader
#     mock_spark.builder.getOrCreate.return_value = mock_spark_instance

#     reader = JSONCloudFilesReader(pipeline_config)
#     df = reader.read()

#     assert df is mock_df
#     mock_reader.schema.assert_called_once_with("dummy_schema")


# @patch("pipeline_framework.reader.readers.json_cloudfiles_reader.SparkSession")
# def test_json_reader_read_with_infer_schema(mock_spark, pipeline_config):
#     # No explicit schema
#     pipeline_config.table_schema = None

#     mock_spark_instance = MagicMock()
#     mock_reader = MagicMock()
#     mock_df = MagicMock(spec=DataFrame)

#     mock_reader.option.return_value = mock_reader
#     mock_reader.load.return_value = mock_df

#     mock_spark_instance.readStream.format.return_value = mock_reader
#     mock_spark.builder.getOrCreate.return_value = mock_spark_instance

#     reader = JSONCloudFilesReader(pipeline_config)
#     df = reader.read()

#     assert df is mock_df
#     mock_reader.option.assert_any_call("cloudFiles.inferColumnTypes", "true")
#     mock_reader.option.assert_any_call(
#         "cloudFiles.schemaEvolutionMode", "addNewColumns"
#     )


@patch("pipeline_framework.reader.readers.json_cloudfiles_reader.SparkSession")
def test_json_reader_applies_additional_options(mock_spark, pipeline_config):
    mock_spark_instance = MagicMock()
    mock_reader = MagicMock()
    mock_df = MagicMock(spec=DataFrame)

    mock_reader.option.return_value = mock_reader
    mock_reader.load.return_value = mock_df

    mock_spark_instance.readStream.format.return_value = mock_reader
    mock_spark.builder.getOrCreate.return_value = mock_spark_instance

    reader = JSONCloudFilesReader(pipeline_config)
    reader.read()

    # Validate custom option applied
    mock_reader.option.assert_any_call("cloudFiles.maxFilesPerTrigger", "10")
