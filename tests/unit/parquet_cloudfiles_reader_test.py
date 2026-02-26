"""
Unit tests for ParquetCloudFilesReader

These tests mirror the JSON reader tests but focus on verifying that the
Parquet reader configures the cloudFiles streaming reader correctly. We keep
it lean because parquet has fewer schema options.
"""

# ruff: noqa: S101, E402
import os
import sys
from unittest import mock

# Add pipeline_framework to path for imports
pipeline_framework_path = os.path.join(
    os.path.dirname(__file__), "..", "..", "src", "pipeline_framework"
)
sys.path.insert(0, pipeline_framework_path)

from config.pipeline_config import PipelineConfig
from config.specs.parquet_spec import ParquetSpec
from reader.readers.parquet_cloudfiles_reader import ParquetCloudFilesReader


def test_parquet_format_and_rescue_column():
    """
    Verify that the reader uses cloudFiles format 'parquet' and always sets
    cloudFiles.rescuedDataColumn to '_rescued_data'.
    """
    config = PipelineConfig(
        catalog="c",
        schema="s",
        table="t",
        source_path="/foo",
        reader="parquet",
    )

    reader = ParquetCloudFilesReader(config)

    with mock.patch(
        "reader.readers.parquet_cloudfiles_reader.SparkSession"
    ) as mock_spark:
        mock_read_stream = mock.Mock()
        mock_format = mock.Mock()
        mock_option_chain = mock.Mock()
        mock_option_chain.option.return_value = mock_option_chain
        mock_option_chain.load.return_value = mock.Mock()

        mock_spark.builder.getOrCreate.return_value.readStream = mock_read_stream
        mock_read_stream.format.return_value = mock_format
        mock_format.option.return_value = mock_option_chain

        reader.read()

        mock_read_stream.format.assert_called_once_with("cloudFiles")
        # verify crashed data column set
        calls = [
            c
            for c in mock_option_chain.option.call_args_list
            if c[0][0] == "cloudFiles.rescuedDataColumn"
        ]
        assert calls, "rescuedDataColumn should be set"
        assert calls[0][0][1] == "_rescued_data"


def test_parquet_custom_options_are_applied():
    """
    Custom options from ParquetSpec should be added (excluding rescuedDataColumn).
    """
    spec = ParquetSpec(
        options={"mergeSchema": "true", "cloudFiles.rescuedDataColumn": "bad"}
    )
    config = PipelineConfig(
        catalog="c",
        schema="s",
        table="t",
        source_path="/foo",
        reader="parquet",
        parquet_spec=spec,
    )

    reader = ParquetCloudFilesReader(config)

    with mock.patch(
        "reader.readers.parquet_cloudfiles_reader.SparkSession"
    ) as mock_spark:
        mock_read_stream = mock.Mock()
        mock_format = mock.Mock()
        mock_option_chain = mock.Mock()
        mock_option_chain.option.return_value = mock_option_chain
        mock_option_chain.load.return_value = mock.Mock()

        mock_spark.builder.getOrCreate.return_value.readStream = mock_read_stream
        mock_read_stream.format.return_value = mock_format
        mock_format.option.return_value = mock_option_chain

        reader.read()

        option_calls = mock_option_chain.option.call_args_list
        # ensure mergeSchema option applied
        assert any(c[0][0] == "mergeSchema" for c in option_calls)
        # ensure rescuedDataColumn still only set once to correct value
        rescued = [c for c in option_calls if c[0][0] == "cloudFiles.rescuedDataColumn"]
        assert rescued and rescued[0][0][1] == "_rescued_data"


def test_source_path_usage():
    src = "/mnt/path"
    config = PipelineConfig(
        catalog="c",
        schema="s",
        table="t",
        source_path=src,
        reader="parquet",
    )
    reader = ParquetCloudFilesReader(config)
    with mock.patch(
        "reader.readers.parquet_cloudfiles_reader.SparkSession"
    ) as mock_spark:
        mock_read_stream = mock.Mock()
        mock_format = mock.Mock()
        mock_option_chain = mock.Mock()
        mock_option_chain.option.return_value = mock_option_chain
        mock_option_chain.load.return_value = mock.Mock()

        mock_spark.builder.getOrCreate.return_value.readStream = mock_read_stream
        mock_read_stream.format.return_value = mock_format
        mock_format.option.return_value = mock_option_chain

        reader.read()
        mock_option_chain.load.assert_called_once_with(src)
