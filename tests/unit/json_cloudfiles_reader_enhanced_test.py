"""
Enhanced unit tests for JSONCloudFilesReader with stronger assertions.

These tests verify:
1. Rescued data column is configured correctly
2. Option call order ensures rescuedDataColumn cannot be overridden
3. All safety features work together (schema evolution + rescued data)
"""

# ruff: noqa: S101, E402
import os
import sys
from unittest import mock

import pytest

# Add pipeline_framework to path for imports
pipeline_framework_path = os.path.join(
    os.path.dirname(__file__), "..", "..", "src", "pipeline_framework"
)
sys.path.insert(0, pipeline_framework_path)

from config.pipeline_config import PipelineConfig
from config.specs.json_spec import JSONSpec
from reader.readers.json_cloudfiles_reader import JSONCloudFilesReader


@pytest.fixture
def mock_spark_reader_chain():
    """Fixture providing a mocked Spark reader chain."""
    mock_chain = mock.Mock()
    mock_chain.option.return_value = mock_chain
    mock_chain.load.return_value = mock.Mock()
    mock_chain.schema.return_value = mock_chain
    return mock_chain


def test_rescued_data_column_is_final_option(mock_spark_reader_chain):
    """
    CRITICAL: Verify rescuedDataColumn is set as the FINAL option in the chain.

    This ensures it cannot be accidentally overridden by subsequent option calls.
    The implementation should set rescuedDataColumn AFTER all custom options.
    """
    config = PipelineConfig(
        catalog="test_catalog",
        schema="test_schema",
        table="test_table",
        source_path="/path/to/source",
        reader_type="json",
    )

    reader = JSONCloudFilesReader(config)

    with mock.patch("reader.readers.json_cloudfiles_reader.SparkSession") as mock_spark:
        mock_spark.builder.getOrCreate.return_value.readStream.format.return_value.option.return_value = (
            mock_spark_reader_chain
        )

        reader.read()

        # Get all option calls in order
        option_calls = mock_spark_reader_chain.option.call_args_list

        # Find ALL rescued data column calls
        rescued_indices = [
            i
            for i, call in enumerate(option_calls)
            if len(call[0]) >= 2 and call[0][0] == "cloudFiles.rescuedDataColumn"
        ]

        # CRITICAL ASSERTION: Exactly one call to rescuedDataColumn
        assert len(rescued_indices) == 1, (
            f"rescuedDataColumn should be set exactly once, found {len(rescued_indices)} calls"
        )

        # CRITICAL ASSERTION: It must be the LAST option call before load()
        rescued_index = rescued_indices[0]
        option_calls_after_rescued = [
            call
            for i, call in enumerate(option_calls)
            if i > rescued_index and call[0][0] != "cloudFiles.rescuedDataColumn"
        ]

        assert len(option_calls_after_rescued) == 0, (
            f"No options should be set after rescuedDataColumn. Found: {option_calls_after_rescued}"
        )

        # Verify the value is correct
        assert option_calls[rescued_index][0][1] == "_rescued_data"

        # Verify load() was called after all options
        assert mock_spark_reader_chain.load.called, "load() must be called"


def test_rescued_data_column_override_prevented(mock_spark_reader_chain):
    """
    Verify custom attempts to override rescuedDataColumn are filtered out.

    Implementation should filter the custom rescuedDataColumn from options
    and set it last to ensure safety.
    """
    # Attempt to override with custom options (should be filtered)
    json_spec = JSONSpec(
        options={
            "cloudFiles.rescuedDataColumn": "wrong_column",
            "multiLine": "true",  # This should be preserved
        }
    )

    config = PipelineConfig(
        catalog="test_catalog",
        schema="test_schema",
        table="test_table",
        source_path="/path/to/source",
        reader_type="json",
        json_spec=json_spec,
    )

    reader = JSONCloudFilesReader(config)

    with mock.patch("reader.readers.json_cloudfiles_reader.SparkSession") as mock_spark:
        mock_spark.builder.getOrCreate.return_value.readStream.format.return_value.option.return_value = (
            mock_spark_reader_chain
        )

        reader.read()

        option_calls = mock_spark_reader_chain.option.call_args_list

        # Find all rescued data column calls
        rescued_calls = [
            call
            for call in option_calls
            if len(call[0]) >= 2 and call[0][0] == "cloudFiles.rescuedDataColumn"
        ]

        # CRITICAL: Only ONE call should exist (custom override was filtered)
        assert len(rescued_calls) == 1, (
            "Custom rescuedDataColumn override should be filtered, only one call should exist"
        )

        # CRITICAL: Value must be _rescued_data (not the attempted override)
        assert rescued_calls[0][0][1] == "_rescued_data", (
            "rescuedDataColumn must be _rescued_data, custom override prevented"
        )

        # Verify other custom options were preserved
        multiline_calls = [
            call for call in option_calls if len(call[0]) >= 2 and call[0][0] == "multiLine"
        ]
        assert len(multiline_calls) == 1, "Custom multiLine option should be preserved"
        assert multiline_calls[0][0][1] == "true"


def test_rescued_data_column_with_schema_evolution(mock_spark_reader_chain):
    """
    Verify rescued data column works alongside schema evolution mode.

    Both safety features should be enabled together for Bronze layer.
    """
    config = PipelineConfig(
        catalog="test_catalog",
        schema="test_schema",
        table="test_table",
        source_path="/path/to/source",
        reader_type="json",
    )

    reader = JSONCloudFilesReader(config)

    with mock.patch("reader.readers.json_cloudfiles_reader.SparkSession") as mock_spark:
        mock_spark.builder.getOrCreate.return_value.readStream.format.return_value.option.return_value = (
            mock_spark_reader_chain
        )

        reader.read()

        option_calls = mock_spark_reader_chain.option.call_args_list

        # Extract all option keys and values
        options_dict = {call[0][0]: call[0][1] for call in option_calls if len(call[0]) >= 2}

        # VERIFY: Both safety features present
        assert "cloudFiles.rescuedDataColumn" in options_dict, (
            "Rescued data column must be set"
        )
        assert options_dict["cloudFiles.rescuedDataColumn"] == "_rescued_data"

        assert "cloudFiles.schemaEvolutionMode" in options_dict, (
            "Schema evolution must be enabled for schema inference"
        )
        assert options_dict["cloudFiles.schemaEvolutionMode"] == "addNewColumns"

        # VERIFY: Schema inference is also enabled
        assert "cloudFiles.inferColumnTypes" in options_dict
        assert options_dict["cloudFiles.inferColumnTypes"] == "true"


def test_rescued_data_column_with_explicit_schema(mock_spark_reader_chain):
    """
    Verify rescuedDataColumn is set even with explicit schema.

    Critical: Rescued data column must be present regardless of schema mode.
    """
    from pyspark.sql.types import StringType, StructField, StructType

    schema = StructType(
        [StructField("id", StringType()), StructField("name", StringType())]
    )

    config = PipelineConfig(
        catalog="test_catalog",
        schema="test_schema",
        table="test_table",
        source_path="/path/to/source",
        reader_type="json",
        table_schema=schema,
    )

    reader = JSONCloudFilesReader(config)

    with mock.patch("reader.readers.json_cloudfiles_reader.SparkSession") as mock_spark:
        mock_spark.builder.getOrCreate.return_value.readStream.format.return_value.option.return_value = (
            mock_spark_reader_chain
        )

        reader.read()

        option_calls = mock_spark_reader_chain.option.call_args_list

        # Verify rescued data column is set
        rescued_calls = [
            call
            for call in option_calls
            if len(call[0]) >= 2 and call[0][0] == "cloudFiles.rescuedDataColumn"
        ]
        assert len(rescued_calls) == 1, (
            "rescuedDataColumn must be set even with explicit schema"
        )
        assert rescued_calls[0][0][1] == "_rescued_data"

        # Verify schema was applied
        mock_spark_reader_chain.schema.assert_called_once_with(schema)

        # Verify schema evolution options NOT set (because we have explicit schema)
        evolution_calls = [
            call
            for call in option_calls
            if len(call[0]) >= 2 and call[0][0] == "cloudFiles.schemaEvolutionMode"
        ]
        assert len(evolution_calls) == 0, (
            "Schema evolution should not be set with explicit schema"
        )


def test_source_path_passed_to_load(mock_spark_reader_chain):
    """
    Verify source_path from config is correctly passed to load().
    """
    source_path = "/mnt/bronze/production/data"
    config = PipelineConfig(
        catalog="test_catalog",
        schema="test_schema",
        table="test_table",
        source_path=source_path,
        reader_type="json",
    )

    reader = JSONCloudFilesReader(config)

    with mock.patch("reader.readers.json_cloudfiles_reader.SparkSession") as mock_spark:
        mock_spark.builder.getOrCreate.return_value.readStream.format.return_value.option.return_value = (
            mock_spark_reader_chain
        )

        reader.read()

        # Verify load was called with exact source path
        mock_spark_reader_chain.load.assert_called_once_with(source_path)


def test_cloudfiles_format_specified(mock_spark_reader_chain):
    """
    Verify cloudFiles format is specified with correct format option.
    """
    config = PipelineConfig(
        catalog="test_catalog",
        schema="test_schema",
        table="test_table",
        source_path="/path/to/source",
        reader_type="json",
    )

    reader = JSONCloudFilesReader(config)

    with mock.patch("reader.readers.json_cloudfiles_reader.SparkSession") as mock_spark:
        mock_read_stream = mock.Mock()
        mock_read_stream.format.return_value.option.return_value = mock_spark_reader_chain

        mock_spark.builder.getOrCreate.return_value.readStream = mock_read_stream

        reader.read()

        # Verify format was called with cloudFiles
        mock_read_stream.format.assert_called_once_with("cloudFiles")

        # Verify cloudFiles.format option set to json
        # In this test setup, the first option() call is made on format.return_value,
        # while subsequent option() calls are chained on mock_spark_reader_chain.
        option_calls = (
            mock_read_stream.format.return_value.option.call_args_list
            + mock_spark_reader_chain.option.call_args_list
        )
        format_calls = [
            call for call in option_calls if len(call[0]) >= 2 and call[0][0] == "cloudFiles.format"
        ]
        assert len(format_calls) == 1
        assert format_calls[0][0][1] == "json"
