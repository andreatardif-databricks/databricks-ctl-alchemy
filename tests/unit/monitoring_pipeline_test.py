"""
Unit tests for the DLT monitoring pipeline.

Tests cover checkpoint management, pipeline discovery, event log querying,
and Datadog integration.
"""

import os

# Import functions to test
import sys
from unittest.mock import MagicMock

from pyspark.sql import SparkSession

sys.path.insert(
    0, os.path.join(os.path.dirname(__file__), "../../src/pipeline_framework")
)

from monitoring_pipeline import (
    get_active_pipelines,
    get_checkpoint_table,
    load_last_timestamp,
    query_dlt_event_logs,
    save_last_timestamp,
)


# Helper function for event log querying tests
def _create_mock_dataframe():
    """Helper to create mock DataFrame with event logs."""
    mock_row = MagicMock()
    mock_row.__getitem__ = MagicMock(
        side_effect=lambda x: {
            "event_type": "PIPELINE_EXECUTION",
            "message": "Test message",
            "timestamp": "2026-03-30T10:30:00",
            "details": '{"test": "data"}',
        }[x]
    )

    mock_df = MagicMock()
    mock_df.collect.return_value = [mock_row]
    return mock_df


# Checkpoint table configuration tests
def test_get_checkpoint_table_external_contractors():
    """Get checkpoint table should return full table name with correct catalog for external_contractors_v4c."""
    result = get_checkpoint_table("external_contractors_v4c")
    assert (
        result
        == "ctl_external_contractors_v4c_silver.commons.dlt_monitoring_checkpoint"
    )


def test_get_checkpoint_table_dev():
    """Get checkpoint table should return full table name with correct catalog for dev."""
    result = get_checkpoint_table("dev")
    assert result == "ctl_dev_silver.commons.dlt_monitoring_checkpoint"


def test_get_checkpoint_table_prod():
    """Get checkpoint table should return full table name with correct catalog for prod."""
    result = get_checkpoint_table("prod")
    assert result == "ctl_prod_silver.commons.dlt_monitoring_checkpoint"


# Checkpoint management tests


def test_load_last_timestamp_table_does_not_exist():
    """Load checkpoint should return None on first run when table doesn't exist."""
    mock_spark = MagicMock(spec=SparkSession)
    mock_spark.catalog.tableExists.return_value = False

    result = load_last_timestamp(environment="dev", spark=mock_spark)

    assert result is None
    mock_spark.catalog.tableExists.assert_called_once()


def test_load_last_timestamp_table_exists_with_data():
    """Load checkpoint should retrieve and return the last processed timestamp from table."""
    mock_spark = MagicMock(spec=SparkSession)
    mock_spark.catalog.tableExists.return_value = True

    mock_row = MagicMock()
    mock_row.__getitem__ = MagicMock(return_value="2026-03-30T10:30:00")
    mock_df = MagicMock()
    mock_df.collect.return_value = [mock_row]
    mock_spark.sql.return_value = mock_df

    result = load_last_timestamp(environment="dev", spark=mock_spark)

    assert result == "2026-03-30T10:30:00"
    mock_spark.sql.assert_called_once()


def test_load_last_timestamp_table_exists_no_data():
    """Load checkpoint should return None when table exists but has no checkpoint records."""
    mock_spark = MagicMock(spec=SparkSession)
    mock_spark.catalog.tableExists.return_value = True

    mock_df = MagicMock()
    mock_df.collect.return_value = []
    mock_spark.sql.return_value = mock_df

    result = load_last_timestamp(environment="dev", spark=mock_spark)

    assert result is None


def test_load_last_timestamp_query_fails():
    """Load checkpoint should handle SQL query failures gracefully and return None."""
    mock_spark = MagicMock(spec=SparkSession)
    mock_spark.catalog.tableExists.return_value = True
    mock_spark.sql.side_effect = Exception("Query failed")

    result = load_last_timestamp(environment="dev", spark=mock_spark)

    assert result is None


def test_save_last_timestamp():
    """Save checkpoint should create DataFrame with environment, timestamp, and job_name fields."""
    mock_spark = MagicMock(spec=SparkSession)
    mock_df = MagicMock()
    mock_spark.createDataFrame.return_value = mock_df

    save_last_timestamp(
        environment="dev", timestamp="2026-03-30T10:30:00", spark=mock_spark
    )

    # Verify DataFrame was created with correct data
    mock_spark.createDataFrame.assert_called_once()
    call_args = mock_spark.createDataFrame.call_args[0][0]
    assert call_args[0]["environment"] == "dev"
    assert call_args[0]["last_timestamp"] == "2026-03-30T10:30:00"
    assert call_args[0]["job_name"] == "dlt_pipeline_monitoring"


def test_save_last_timestamp_write_fails():
    """Save checkpoint should handle write failures gracefully without raising exceptions."""
    mock_spark = MagicMock(spec=SparkSession)
    mock_spark.createDataFrame.side_effect = Exception("Write failed")

    # Should not raise exception
    save_last_timestamp(
        environment="dev", timestamp="2026-03-30T10:30:00", spark=mock_spark
    )


# Pipeline discovery tests
def test_get_active_pipelines_finds_lakeflow_pipelines():
    """Discover pipelines should filter for those containing 'salesforce-bronze-dlt-pipeline' in spec."""
    mock_client = MagicMock()

    # Mock pipeline list
    mock_pipeline1 = MagicMock()
    mock_pipeline1.pipeline_id = "pipeline-1"
    mock_pipeline2 = MagicMock()
    mock_pipeline2.pipeline_id = "pipeline-2"

    mock_client.pipelines.list_pipelines.return_value = [mock_pipeline1, mock_pipeline2]

    # Mock pipeline details with lakeflow indicator
    mock_details1 = MagicMock()
    mock_details1.spec = "salesforce-bronze-dlt-pipeline"
    mock_details2 = MagicMock()
    mock_details2.spec = "other-pipeline"

    mock_client.pipelines.get.side_effect = [mock_details1, mock_details2]

    result = get_active_pipelines(workspace_client=mock_client)

    assert len(result) == 1
    assert result[0] == "pipeline-1"


def test_get_active_pipelines_handles_missing_spec():
    """Discover pipelines should skip pipelines with None spec without crashing."""
    mock_client = MagicMock()

    mock_pipeline = MagicMock()
    mock_pipeline.pipeline_id = "pipeline-1"
    mock_client.pipelines.list_pipelines.return_value = [mock_pipeline]

    mock_details = MagicMock()
    mock_details.spec = None
    mock_client.pipelines.get.return_value = mock_details

    result = get_active_pipelines(workspace_client=mock_client)

    assert len(result) == 0


def test_get_active_pipelines_handles_get_failure():
    """Discover pipelines should continue to next pipeline if API call fails for one."""
    mock_client = MagicMock()

    mock_pipeline = MagicMock()
    mock_pipeline.pipeline_id = "pipeline-1"
    mock_client.pipelines.list_pipelines.return_value = [mock_pipeline]

    mock_client.pipelines.get.side_effect = Exception("API error")

    result = get_active_pipelines(workspace_client=mock_client)

    assert len(result) == 0


def test_get_active_pipelines_empty_workspace():
    """Discover pipelines should return empty list when no pipelines exist in workspace."""
    mock_client = MagicMock()
    mock_client.pipelines.list_pipelines.return_value = []

    result = get_active_pipelines(workspace_client=mock_client)

    assert len(result) == 0


# Event log querying tests
def test_query_dlt_event_logs_no_pipelines():
    """Query event logs should return empty list when no pipeline IDs provided."""
    mock_spark = MagicMock(spec=SparkSession)

    result = query_dlt_event_logs(spark=mock_spark, pipeline_ids=[])

    assert result == []
    mock_spark.sql.assert_not_called()


def test_query_dlt_event_logs_first_run():
    """Query event logs should fetch all logs when no checkpoint timestamp provided (first run)."""
    mock_spark = MagicMock(spec=SparkSession)

    mock_row = MagicMock()
    mock_row.__getitem__ = MagicMock(
        side_effect=lambda x: {
            "event_type": "PIPELINE_EXECUTION",
            "message": "Pipeline started",
            "timestamp": "2026-03-30T10:30:00",
            "details": '{"status": "running"}',
        }[x]
    )

    mock_df = MagicMock()
    mock_df.collect.return_value = [mock_row]
    mock_spark.sql.return_value = mock_df

    result = query_dlt_event_logs(
        spark=mock_spark, pipeline_ids=["pipeline-1"], from_timestamp=None
    )

    assert len(result) == 1
    assert result[0]["pipeline_id"] == "pipeline-1"
    assert result[0]["event_type"] == "PIPELINE_EXECUTION"
    assert result[0]["message"] == "Pipeline started"


def test_query_dlt_event_logs_incremental():
    """Query event logs should filter by checkpoint timestamp to get only new logs (incremental mode)."""
    mock_spark = MagicMock(spec=SparkSession)

    mock_row = MagicMock()
    mock_row.__getitem__ = MagicMock(
        side_effect=lambda x: {
            "event_type": "PIPELINE_EXECUTION",
            "message": "Pipeline completed",
            "timestamp": "2026-03-30T11:30:00",
            "details": None,
        }[x]
    )

    mock_df = MagicMock()
    mock_df.collect.return_value = [mock_row]
    mock_spark.sql.return_value = mock_df

    result = query_dlt_event_logs(
        spark=mock_spark,
        pipeline_ids=["pipeline-1"],
        from_timestamp="2026-03-30T10:30:00",
    )

    assert len(result) == 1
    # Verify time filter was included in query
    call_args = mock_spark.sql.call_args[0][0]
    assert "2026-03-30T10:30:00" in call_args


def test_query_dlt_event_logs_query_fails_continues():
    """Query event logs should continue to next pipeline if one pipeline query fails (fault tolerance)."""
    mock_spark = MagicMock(spec=SparkSession)

    # First pipeline fails, second succeeds
    mock_spark.sql.side_effect = [
        Exception("Query failed"),  # First pipeline
        _create_mock_dataframe(),  # Second pipeline
    ]

    result = query_dlt_event_logs(
        spark=mock_spark, pipeline_ids=["pipeline-1", "pipeline-2"], from_timestamp=None
    )

    # Should have logs from second pipeline only
    assert len(result) == 1
    assert result[0]["pipeline_id"] == "pipeline-2"


def test_query_dlt_event_logs_multiple_pipelines():
    """Query event logs should execute one query per pipeline when multiple pipeline IDs provided."""
    mock_spark = MagicMock(spec=SparkSession)
    mock_spark.sql.return_value = _create_mock_dataframe()

    query_dlt_event_logs(spark=mock_spark, pipeline_ids=["pipeline-1", "pipeline-2"])

    # Should query each pipeline
    assert mock_spark.sql.call_count == 2
