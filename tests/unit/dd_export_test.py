"""
Unit tests for dd_export.py - Datadog Event Export DLT Pipeline

Tests cover:
- Event log table discovery via route_to_datadog
- Datadog batch transformations via push_to_datadog_batch
- DLT sink operations via push_to_datadog
- Error handling and logging
"""

import os

# Import functions to test
import sys
from datetime import datetime
from unittest.mock import MagicMock, patch

import pytest
from pyspark.sql import DataFrame, Row, SparkSession
from pyspark.sql.types import (
    StringType,
    StructField,
    StructType,
    TimestampType,
)

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../../src"))

from pipeline_framework.dd_export import (
    push_to_datadog_batch,
)


@pytest.fixture
def spark():
    """Create a SparkSession for testing."""
    return (
        SparkSession.builder.master("local[1]").appName("test-dd-export").getOrCreate()
    )


@pytest.fixture
def mock_spark():
    """Create a mocked SparkSession."""
    mock = MagicMock(spec=SparkSession)
    mock.conf.get = MagicMock()
    return mock


@pytest.fixture
def sample_event_log_schema():
    """Sample schema for event log tables."""
    return StructType(
        [
            StructField("event_type", StringType(), True),
            StructField("message", StringType(), True),
            StructField("timestamp", TimestampType(), True),
            StructField(
                "origin",
                StructType([StructField("pipeline_id", StringType(), True)]),
                True,
            ),
            StructField("details", StringType(), True),
            StructField("_datadog_tags", StringType(), True),
        ]
    )


@pytest.fixture
def sample_event_rows(sample_event_log_schema):
    """Create sample event log rows."""
    return [
        Row(
            event_type="RUN_FAILURE",
            message="Pipeline run failed",
            timestamp=datetime(2026, 4, 27, 10, 30, 45),
            origin=Row(pipeline_id="bronze-pipeline"),
            details='{"error": "timeout"}',
            _datadog_tags="env:dev",
        ),
        Row(
            event_type="RUN_SUCCESS",
            message="Pipeline run succeeded",
            timestamp=datetime(2026, 4, 27, 10, 35, 20),
            origin=Row(pipeline_id="silver-pipeline"),
            details='{"duration_ms": 1500}',
            _datadog_tags="env:dev",
        ),
    ]


def test_empty_batch_handling(mock_spark):
    """Verify that push_to_datadog_batch gracefully handles empty DataFrames.

    When collect() returns no rows, the function should log a warning
    and return early without attempting to transform or push empty data.
    """
    mock_df = MagicMock(spec=DataFrame)
    mock_df.collect.return_value = []

    with patch(
        "pipeline_framework.dd_export.SparkSession.getActiveSession",
        return_value=mock_spark,
    ):
        with patch("pipeline_framework.dd_export.logger"):
            push_to_datadog_batch(mock_df, batch_id=1, environment="dev")

    # Should complete without error
    mock_df.collect.assert_called_once()


def test_row_transformation_to_datadog_format(mock_spark, sample_event_rows):
    """Verify that DLT event rows are correctly transformed to Datadog API format.

    Ensures that each row is converted to include required Datadog fields:
    ddsource, service, env, pipeline_id, event_type, message, timestamp, details, and tags.
    """
    mock_df = MagicMock(spec=DataFrame)
    mock_df.collect.return_value = sample_event_rows

    mock_client = MagicMock()
    mock_client.push_metrics = MagicMock()

    with patch(
        "pipeline_framework.dd_export.SparkSession.getActiveSession",
        return_value=mock_spark,
    ):
        with patch(
            "pipeline_framework.dd_export.MonitoringClient.from_secret_scope",
            return_value=mock_client,
        ):
            with patch("pipeline_framework.dd_export.logger"):
                push_to_datadog_batch(mock_df, batch_id=1, environment="dev")

    # Verify push_metrics was called with entries
    assert mock_client.push_metrics.called
    call_args = mock_client.push_metrics.call_args
    entries = call_args[0][0]

    assert len(entries) == 2
    assert entries[0]["event_type"] == "RUN_FAILURE"
    assert entries[0]["ddsource"] == "databricks"
    assert entries[0]["env"] == "dev"
    assert entries[0]["service"] == "AlchemyTest"


def test_row_collection_failure(mock_spark):
    """Verify that exceptions during batch collection are properly raised.

    When DataFrame.collect() fails (e.g., due to Spark errors),
    the function should propagate the exception to prevent silent failures.
    """
    mock_df = MagicMock(spec=DataFrame)
    mock_df.collect.side_effect = RuntimeError("Collection failed")

    with patch(
        "pipeline_framework.dd_export.SparkSession.getActiveSession",
        return_value=mock_spark,
    ):
        with patch("pipeline_framework.dd_export.logger"):
            with pytest.raises(Exception) as exc_info:  # noqa: B017
                push_to_datadog_batch(mock_df, batch_id=1, environment="dev")

            # Verify the exception message contains the expected error context
            assert "Failed to push batch 1 to Datadog" in str(exc_info.value)


def test_missing_row_fields_handled(mock_spark):
    """Verify that rows with None/missing fields are handled without errors.

    Ensures that the transformation function uses .get() for optional fields
    and doesn't crash when message, details, or tags are None.
    """
    mock_df = MagicMock(spec=DataFrame)

    # Create row with missing some fields
    incomplete_row = Row(
        event_type="RUN_FAILURE",
        message=None,
        timestamp=datetime(2026, 4, 27, 10, 30, 45),
        origin=Row(pipeline_id="bronze-pipeline"),
        details=None,
        _datadog_tags=None,
    )

    mock_df.collect.return_value = [incomplete_row]

    mock_client = MagicMock()

    with patch(
        "pipeline_framework.dd_export.SparkSession.getActiveSession",
        return_value=mock_spark,
    ):
        with patch(
            "pipeline_framework.dd_export.MonitoringClient.from_secret_scope",
            return_value=mock_client,
        ):
            with patch("pipeline_framework.dd_export.logger"):
                push_to_datadog_batch(mock_df, batch_id=1, environment="dev")

    # Should handle None values gracefully
    assert mock_client.push_metrics.called


def test_push_metrics_failure(mock_spark, sample_event_rows):
    """Verify that Datadog API push failures are properly reported to the caller.

    When MonitoringClient.push_metrics() throws an exception (e.g., API error),
    the function should wrap it and raise with contextual error details.
    """
    mock_df = MagicMock(spec=DataFrame)
    mock_df.collect.return_value = sample_event_rows

    mock_client = MagicMock()
    mock_client.push_metrics.side_effect = Exception("API error")

    with patch(
        "pipeline_framework.dd_export.SparkSession.getActiveSession",
        return_value=mock_spark,
    ):
        with patch(
            "pipeline_framework.dd_export.MonitoringClient.from_secret_scope",
            return_value=mock_client,
        ):
            with patch("pipeline_framework.dd_export.logger"):
                with pytest.raises(Exception) as exc_info:
                    push_to_datadog_batch(mock_df, batch_id=1, environment="dev")

                assert "Failed to push batch" in str(exc_info.value)


def test_row_transformation_exception_handling(mock_spark):
    """Verify that exceptions during row transformation are raised and not silently caught.

    When accessing nested fields (e.g., origin.pipeline_id) on None values,
    the exception should be raised immediately to surface data quality issues.
    """
    mock_df = MagicMock(spec=DataFrame)

    # Create a row that will cause an exception during transformation
    bad_row = Row(
        event_type="RUN_FAILURE",
        message="test",
        timestamp=datetime(2026, 4, 27, 10, 30, 45),
        origin=None,  # This will cause AttributeError when accessing .pipeline_id
        details=None,
        _datadog_tags=None,
    )

    mock_df.collect.return_value = [bad_row]

    with patch(
        "pipeline_framework.dd_export.SparkSession.getActiveSession",
        return_value=mock_spark,
    ):
        with patch("pipeline_framework.dd_export.logger"):
            with pytest.raises(Exception) as exc_info:  # noqa: B017
                push_to_datadog_batch(mock_df, batch_id=1, environment="dev")

            # Verify the exception wraps the transformation error
            assert "Failed to push batch 1 to Datadog" in str(exc_info.value)
            assert "pipeline_id" in str(exc_info.value)


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
