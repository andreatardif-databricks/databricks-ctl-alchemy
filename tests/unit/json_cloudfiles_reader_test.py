"""
Unit tests for JSONCloudFilesReader

These tests verify that the rescued data column configuration is correctly applied
to prevent silent data loss in the Bronze layer. Since cloudFiles is a Databricks
runtime feature, we use mocks to verify the reader configuration.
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
from config.specs.json_spec import JSONSpec
from reader.readers.json_cloudfiles_reader import JSONCloudFilesReader


def test_rescued_data_column_with_default_config():
    """
    Test that rescuedDataColumn is set when initializing with minimal config.

    Validates:
    - Rescued data column option is applied
    - Schema inference is used when no schema provided
    - Reader chain is correctly constructed
    """
    # Create minimal config
    config = PipelineConfig(
        catalog="test_catalog",
        schema="test_schema",
        table="test_table",
        source_path="/path/to/source",
        reader_type="json",
    )

    # Create reader
    reader = JSONCloudFilesReader(config)

    # Mock Spark session and reader chain
    with mock.patch("reader.readers.json_cloudfiles_reader.SparkSession") as mock_spark:
        mock_read_stream = mock.Mock()
        mock_format = mock.Mock()
        # Create a mock that returns itself for chaining
        mock_option_chain = mock.Mock()
        mock_option_chain.option.return_value = mock_option_chain
        mock_option_chain.load.return_value = mock.Mock()

        mock_spark.builder.getOrCreate.return_value.readStream = mock_read_stream
        mock_read_stream.format.return_value = mock_format
        mock_format.option.return_value = mock_option_chain

        # Execute read
        reader.read()

        # Verify format was called with cloudFiles
        mock_read_stream.format.assert_called_once_with("cloudFiles")

        # Verify rescued data column option was set
        # Find the call with rescuedDataColumn
        rescued_data_calls = [
            call
            for call in mock_option_chain.option.call_args_list
            if len(call[0]) >= 2 and call[0][0] == "cloudFiles.rescuedDataColumn"
        ]
        assert len(rescued_data_calls) > 0, (
            "cloudFiles.rescuedDataColumn option should be set"
        )
        assert rescued_data_calls[0][0][1] == "_rescued_data", (
            "rescuedDataColumn should be set to _rescued_data"
        )


def test_rescued_data_column_with_explicit_schema():
    """
    Test that rescuedDataColumn is set even when explicit schema is provided.

    This is critical: the rescue column must be present regardless of schema mode.

    Validates:
    - Rescued data column option is applied with explicit schema
    - Schema is passed to reader
    - Schema inference options are NOT applied when schema is explicit
    """
    from pyspark.sql.types import StringType, StructField, StructType

    # Create config with explicit schema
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

    # Mock Spark session and reader chain
    with mock.patch("reader.readers.json_cloudfiles_reader.SparkSession") as mock_spark:
        mock_read_stream = mock.Mock()
        mock_format = mock.Mock()
        # Create a mock that returns itself for chaining
        mock_option_chain = mock.Mock()
        mock_option_chain.option.return_value = mock_option_chain
        mock_option_chain.schema.return_value = mock_option_chain
        mock_option_chain.load.return_value = mock.Mock()

        mock_spark.builder.getOrCreate.return_value.readStream = mock_read_stream
        mock_read_stream.format.return_value = mock_format
        mock_format.option.return_value = mock_option_chain

        # Execute read
        reader.read()

        # Verify rescued data column option was set
        rescued_data_calls = [
            call
            for call in mock_option_chain.option.call_args_list
            if len(call[0]) >= 2 and call[0][0] == "cloudFiles.rescuedDataColumn"
        ]
        assert len(rescued_data_calls) > 0, (
            "cloudFiles.rescuedDataColumn must be set even with explicit schema"
        )
        assert rescued_data_calls[0][0][1] == "_rescued_data"

        # Verify schema was applied
        mock_option_chain.schema.assert_called_once_with(schema)


def test_rescued_data_column_with_custom_options():
    """
    Test that custom options don't override the rescued data column.

    Validates:
    - Custom options from JSONSpec are applied
    - Rescued data column option is still present
    - Custom options don't accidentally remove safety features
    """
    # Create config with custom options
    json_spec = JSONSpec(options={"multiLine": "true", "dateFormat": "yyyy-MM-dd"})
    config = PipelineConfig(
        catalog="test_catalog",
        schema="test_schema",
        table="test_table",
        source_path="/path/to/source",
        reader_type="json",
        json_spec=json_spec,
    )

    reader = JSONCloudFilesReader(config)

    # Mock Spark session
    with mock.patch("reader.readers.json_cloudfiles_reader.SparkSession") as mock_spark:
        mock_read_stream = mock.Mock()
        mock_format = mock.Mock()
        # Create a mock that returns itself for chaining
        mock_option_chain = mock.Mock()
        mock_option_chain.option.return_value = mock_option_chain
        mock_option_chain.load.return_value = mock.Mock()

        mock_spark.builder.getOrCreate.return_value.readStream = mock_read_stream
        mock_read_stream.format.return_value = mock_format
        mock_format.option.return_value = mock_option_chain

        # Execute read
        reader.read()

        # Collect all option calls
        option_calls = mock_option_chain.option.call_args_list

        # Verify rescued data column is set
        rescued_calls = [
            call
            for call in option_calls
            if len(call[0]) >= 2 and call[0][0] == "cloudFiles.rescuedDataColumn"
        ]
        assert len(rescued_calls) > 0, "rescuedDataColumn must be set"
        assert rescued_calls[0][0][1] == "_rescued_data"

        # Verify custom options are applied
        multiline_calls = [
            call
            for call in option_calls
            if len(call[0]) >= 2 and call[0][0] == "multiLine"
        ]
        assert len(multiline_calls) > 0, "Custom multiLine option should be applied"


def test_schema_evolution_mode_compatibility():
    """
    Test that schema evolution mode and rescued data column work together.

    Validates:
    - Schema evolution mode is set when no explicit schema
    - Rescued data column is present alongside schema evolution
    - Both safety features are enabled simultaneously
    """
    config = PipelineConfig(
        catalog="test_catalog",
        schema="test_schema",
        table="test_table",
        source_path="/path/to/source",
        reader_type="json",
    )

    reader = JSONCloudFilesReader(config)

    # Mock Spark session
    with mock.patch("reader.readers.json_cloudfiles_reader.SparkSession") as mock_spark:
        mock_read_stream = mock.Mock()
        mock_format = mock.Mock()
        # Create a mock that returns itself for chaining
        mock_option_chain = mock.Mock()
        mock_option_chain.option.return_value = mock_option_chain
        mock_option_chain.load.return_value = mock.Mock()

        mock_spark.builder.getOrCreate.return_value.readStream = mock_read_stream
        mock_read_stream.format.return_value = mock_format
        mock_format.option.return_value = mock_option_chain

        # Execute read
        reader.read()

        # Collect all option calls
        option_calls = mock_option_chain.option.call_args_list

        # Verify schema evolution mode
        evolution_calls = [
            call
            for call in option_calls
            if len(call[0]) >= 2 and call[0][0] == "cloudFiles.schemaEvolutionMode"
        ]
        assert len(evolution_calls) > 0, "Schema evolution should be enabled"
        assert evolution_calls[0][0][1] == "addNewColumns"

        # Verify rescued data column
        rescued_calls = [
            call
            for call in option_calls
            if len(call[0]) >= 2 and call[0][0] == "cloudFiles.rescuedDataColumn"
        ]
        assert len(rescued_calls) > 0, "Rescued data column should be enabled"
        assert rescued_calls[0][0][1] == "_rescued_data"


def test_rescued_data_column_cannot_be_overridden():
    """
    Test that rescued data column cannot be overridden by custom options.

    This ensures the safety net cannot be accidentally disabled.

    Validates:
    - Rescued data column is always set to _rescued_data
    - Custom attempts to override are filtered out
    - The final rescued data column value is always _rescued_data
    """
    # Try to override with custom options (this should be filtered out)
    json_spec = JSONSpec(options={"cloudFiles.rescuedDataColumn": "wrong_column"})
    config = PipelineConfig(
        catalog="test_catalog",
        schema="test_schema",
        table="test_table",
        source_path="/path/to/source",
        reader_type="json",
        json_spec=json_spec,
    )

    reader = JSONCloudFilesReader(config)

    # Mock Spark session
    with mock.patch("reader.readers.json_cloudfiles_reader.SparkSession") as mock_spark:
        mock_read_stream = mock.Mock()
        mock_format = mock.Mock()
        # Create a mock that returns itself for chaining
        mock_option_chain = mock.Mock()
        mock_option_chain.option.return_value = mock_option_chain
        mock_option_chain.load.return_value = mock.Mock()

        mock_spark.builder.getOrCreate.return_value.readStream = mock_read_stream
        mock_read_stream.format.return_value = mock_format
        mock_format.option.return_value = mock_option_chain

        # Execute read
        reader.read()

        # Collect all option calls
        option_calls = mock_option_chain.option.call_args_list

        # Find all rescued data column calls
        rescued_calls = [
            call
            for call in option_calls
            if len(call[0]) >= 2 and call[0][0] == "cloudFiles.rescuedDataColumn"
        ]

        # Verify that exactly ONE call to rescuedDataColumn exists
        # (the custom override should have been filtered out)
        assert len(rescued_calls) == 1, (
            "rescuedDataColumn should be set exactly once (override prevented)"
        )

        # Verify the value is always _rescued_data (not the attempted override)
        assert rescued_calls[0][0][1] == "_rescued_data", (
            "rescuedDataColumn must be _rescued_data, custom override should be prevented"
        )


def test_source_path_is_used():
    """
    Test that the source path from config is used in load().

    Validates:
    - source_path from PipelineConfig is passed to reader.load()
    """
    source_path = "/mnt/bronze/test/data"
    config = PipelineConfig(
        catalog="test_catalog",
        schema="test_schema",
        table="test_table",
        source_path=source_path,
        reader_type="json",
    )

    reader = JSONCloudFilesReader(config)

    # Mock Spark session
    with mock.patch("reader.readers.json_cloudfiles_reader.SparkSession") as mock_spark:
        mock_read_stream = mock.Mock()
        mock_format = mock.Mock()
        # Create a mock that returns itself for chaining
        mock_option_chain = mock.Mock()
        mock_option_chain.option.return_value = mock_option_chain
        mock_option_chain.load.return_value = mock.Mock()

        mock_spark.builder.getOrCreate.return_value.readStream = mock_read_stream
        mock_read_stream.format.return_value = mock_format
        mock_format.option.return_value = mock_option_chain

        # Execute read
        reader.read()

        # Verify load was called with correct path
        mock_option_chain.load.assert_called_once_with(source_path)
