"""
Unit tests for Merge Loader deduplication logic.

NOTE: These tests validate deduplication behavior using PySpark window functions
to simulate what CDC apply_changes does. They do NOT test the actual Databricks
Delta Live Tables merge/upsert operations, which can only be validated through
integration tests in a live DLT pipeline.
"""

# ruff: noqa: S101, E402
import os
import sys
from datetime import datetime, timedelta
from unittest.mock import MagicMock, Mock, patch

import pytest
from chispa.dataframe_comparer import assert_df_equality
from pyspark.sql import SparkSession

# Add pipeline_framework to path for imports
pipeline_framework_path = os.path.join(
    os.path.dirname(__file__), "..", "..", "src", "pipeline_framework"
)
sys.path.insert(0, pipeline_framework_path)

from config.pipeline_config import PipelineConfig
from loader.loaders.merge_loader import MergeLoader


@pytest.fixture
def sample_data_1000(spark: SparkSession):
    """Generate 1000 sample records for testing"""
    base_time = datetime(2024, 1, 1, 0, 0, 0)
    data = [
        (
            i,
            f"user_{i % 100}",
            f"session_{i}",
            base_time + timedelta(seconds=i),
            f"message_{i}",
        )
        for i in range(1000)
    ]
    return spark.createDataFrame(
        data, ["id", "user_id", "session_id", "enqueue_time", "message"]
    )


@pytest.fixture
def duplicate_data_1000(spark: SparkSession):
    """Generate 1000 records with duplicates to test deduplication"""
    base_time = datetime(2024, 1, 1, 0, 0, 0)
    data = []

    # Create 1000 records where every ID appears twice with different timestamps
    for i in range(500):
        # Older version
        data.append(
            (
                i,
                f"user_{i % 100}",
                f"session_{i}",
                base_time + timedelta(seconds=i),
                f"old_message_{i}",
            )
        )
        # Newer version (should win in merge)
        data.append(
            (
                i,
                f"user_{i % 100}",
                f"session_{i}",
                base_time + timedelta(seconds=i + 500),
                f"new_message_{i}",
            )
        )

    return spark.createDataFrame(
        data, ["id", "user_id", "session_id", "enqueue_time", "message"]
    )


@pytest.fixture
def expected_deduped_data_1000(spark: SparkSession):
    """Expected result after deduplication - only newer versions"""
    base_time = datetime(2024, 1, 1, 0, 0, 0)
    data = [
        (
            i,
            f"user_{i % 100}",
            f"session_{i}",
            base_time + timedelta(seconds=i + 500),
            f"new_message_{i}",
        )
        for i in range(500)
    ]
    return spark.createDataFrame(
        data, ["id", "user_id", "session_id", "enqueue_time", "message"]
    )


def test_deduplication_logic_with_1000_records(
    duplicate_data_1000, expected_deduped_data_1000, spark: SparkSession
):
    """Test deduplication logic using window functions on 1000 records.

    This simulates the expected behavior of CDC apply_changes:
    - Partitions by primary key (id)
    - Orders by sequence_by column DESC (latest first)
    - Keeps only the newest record for each key
    - Results in 500 unique records from 1,000 duplicates
    """
    from pyspark.sql import Window
    from pyspark.sql.functions import desc, row_number

    # Simulate what CDC merge does: keep latest record based on sequence_by
    window_spec = Window.partitionBy("id").orderBy(desc("enqueue_time"))
    deduped = (
        duplicate_data_1000.withColumn("rn", row_number().over(window_spec))
        .filter("rn = 1")
        .drop("rn")
    )

    # Should have 500 records after dedup
    assert deduped.count() == 500

    # Verify deduped data matches expected (newer messages)
    assert_df_equality(
        deduped.orderBy("id"),
        expected_deduped_data_1000.orderBy("id"),
        ignore_nullable=True,
    )


# =============================================================================
# CDC Flow Integration Tests
#
# These tests verify that MergeLoader correctly integrates with
# StreamingTableBuilder to register CDC flows with proper parameters
# =============================================================================


@patch("loader.loaders.merge_loader.StreamingTableBuilder.register_streaming_table")
@patch("loader.loaders.merge_loader.StreamingTableBuilder.register_view")
@patch("loader.loaders.merge_loader.StreamingTableBuilder.register_cdc_flow")
@patch("loader.loaders.merge_loader.StreamingTableBuilder.quarantine_merge_flow")
def test_merge_loader_registers_cdc_flow_correctly(
    mock_quarantine, mock_cdc, mock_view, mock_streaming, spark: SparkSession
):
    """
    Verify MergeLoader calls StreamingTableBuilder.register_cdc_flow with correct params.

    This test ensures:
    - CDC flow is registered with correct target table name
    - Primary keys are passed from config
    - sequence_by column is passed correctly
    - Flow is registered after streaming table and view
    """
    mock_spark = MagicMock()
    # Optionally mock the return of the table check
    mock_spark.sql.return_value.count.return_value = 0
    config = PipelineConfig(
        table="test_table",
        spark=mock_spark,
        primary_keys=["id"],
        sequence_by=["enqueue_time"],
        loader="merge",
        metadata={"layer": "silver"},
        source_catalog="silver_catalog",
        source_schema="silver_schema",
        target_catalog="silver_catalog",
        target_schema="silver_schema",
    )

    loader = MergeLoader(config)
    loader.spark = spark
    loader.build_and_register(reader=Mock(), transformer=None)

    # Verify all components were called
    assert mock_streaming.called, "Streaming table must be registered"
    assert mock_view.called, "View must be registered"
    assert mock_cdc.called, "CDC flow must be registered"
    assert mock_quarantine.called, "Quarantine flow must be registered for Silver layer"

    # Verify CDC flow was called with exact parameters
    mock_cdc.assert_called_once()
    call_kwargs = mock_cdc.call_args.kwargs

    # CRITICAL ASSERTIONS:
    assert call_kwargs["target"] == "silver_catalog.silver_schema.test_table", (
        "Target must be fully qualified table name from layer defaults"
    )
    assert call_kwargs["primary_keys"] == ["id"], "Primary keys must match config"
    # Source event time MUST come before last_modified_time. Auto CDC compares
    # the list lexicographically as a struct, so prepending an ingestion-time
    # column would let replays overwrite newer source data. See:
    # vault/data-eng/debug/auto-cdc-sequence-by-ordering.md
    assert call_kwargs["sequence_by"] == ["enqueue_time", "last_modified_time"], (
        "Source event column must dominate; last_modified_time is tiebreaker only"
    )
    assert call_kwargs["source"] == "silver_catalog_silver_schema_test_table_view", (
        f"Source must be the view name with dots replaced {call_kwargs['source']}"
    )
    assert call_kwargs["stored_as_scd_type"] == 1, "Default SCD type should be 1"


@patch("loader.loaders.merge_loader.StreamingTableBuilder.register_streaming_table")
@patch("loader.loaders.merge_loader.StreamingTableBuilder.register_view")
@patch("loader.loaders.merge_loader.StreamingTableBuilder.register_cdc_flow")
@patch("loader.loaders.merge_loader.StreamingTableBuilder.quarantine_merge_flow")
def test_merge_loader_creates_quarantine_table_for_silver(
    mock_quarantine, mock_cdc, mock_view, mock_streaming, spark: SparkSession
):
    """
    Verify quarantine table is ONLY created for Silver layer.

    This ensures error handling is properly configured at the Silver layer
    where data quality expectations are enforced.
    """
    config = PipelineConfig(
        table="test_table",
        primary_keys=["id"],
        sequence_by=["updated_at"],
        loader="merge",
        metadata={"layer": "silver"},
        target_catalog="test_catalog",
        target_schema="test_schema",
    )

    loader = MergeLoader(config)
    loader.spark = spark
    loader.build_and_register(reader=Mock(), transformer=None)

    # VERIFY: Silver layer creates quarantine table
    assert mock_quarantine.called, "Silver layer must create quarantine table"

    # Verify quarantine parameters
    quarantine_call = mock_quarantine.call_args.kwargs
    assert quarantine_call["target"] == (
        "test_catalog.test_schema.test_table_quarantine"
    ), "Quarantine table name must have _quarantine suffix"
    assert quarantine_call["condition"] == "error_details IS NOT NULL", (
        "Quarantine must filter for error rows only"
    )
    assert quarantine_call["flow_name"] == (
        "test_catalog.test_schema.test_table_quarantine_quarantine_merge"
    ), "Flow name must be unique"


@patch("loader.loaders.merge_loader.StreamingTableBuilder.register_streaming_table")
@patch("loader.loaders.merge_loader.StreamingTableBuilder.register_view")
@patch("loader.loaders.merge_loader.StreamingTableBuilder.register_cdc_flow")
@patch("loader.loaders.merge_loader.StreamingTableBuilder.quarantine_merge_flow")
def test_merge_loader_bronze_no_quarantine(
    mock_quarantine, mock_cdc, mock_view, mock_streaming, spark: SparkSession
):
    """
    Verify Bronze layer does NOT create quarantine table.

    Bronze layer uses rescued_data column for malformed records,
    not quarantine tables.
    """
    mock_spark = MagicMock()
    config = PipelineConfig(
        table="test_table",
        primary_keys=["id"],
        loader="merge",
        metadata={"layer": "bronze"},
        spark=mock_spark,
    )

    loader = MergeLoader(config)
    loader.spark = spark
    loader.build_and_register(reader=Mock(), transformer=None)

    # VERIFY: Bronze layer does NOT call quarantine
    assert not mock_quarantine.called, "Bronze layer must NOT create quarantine table"

    # But CDC flow should still be registered
    assert mock_cdc.called, "CDC flow should still be registered for Bronze"


@patch("loader.loaders.merge_loader.StreamingTableBuilder.register_streaming_table")
@patch("loader.loaders.merge_loader.StreamingTableBuilder.register_view")
@patch("loader.loaders.merge_loader.StreamingTableBuilder.register_cdc_flow")
def test_merge_loader_without_catalog_schema(mock_cdc, mock_view, mock_streaming):
    """
    Verify MergeLoader works without catalog/schema (simple table names).

    This tests backward compatibility with non-Unity Catalog deployments.
    """
    mock_spark = MagicMock()
    config = PipelineConfig(
        table="simple_table",
        primary_keys=["id"],
        sequence_by=["timestamp"],
        loader="merge",
        spark=mock_spark,
    )

    loader = MergeLoader(config)
    loader.build_and_register(reader=Mock(), transformer=None)

    # Verify CDC flow was called with simple names
    call_kwargs = mock_cdc.call_args.kwargs
    assert call_kwargs["target"] == "simple_table", (
        "Target should be simple table name without catalog/schema"
    )
    assert call_kwargs["source"] == "simple_table_view", (
        "Source should be simple view name"
    )


@patch("loader.loaders.merge_loader.StreamingTableBuilder.register_streaming_table")
@patch("loader.loaders.merge_loader.StreamingTableBuilder.register_view")
@patch("loader.loaders.merge_loader.StreamingTableBuilder.register_cdc_flow")
@patch("loader.loaders.merge_loader.is_table_exist", return_value=True)
def test_merge_loader_uses_unqualified_reprocessing_table_without_catalog(
    mock_table_exists, mock_cdc, mock_view, mock_streaming
):
    """MergeLoader should resolve and read reprocessing table consistently."""
    mock_spark = MagicMock()
    mock_df = MagicMock()
    filtered_df = MagicMock()
    filtered_df.isEmpty.return_value = True
    mock_df.filter.return_value = filtered_df
    mock_spark.table.return_value = mock_df

    config = PipelineConfig(
        table="simple_table",
        primary_keys=["id"],
        sequence_by=["timestamp"],
        loader="merge",
        metadata={"layer": "bronze"},
        spark=mock_spark,
    )

    loader = MergeLoader(config)
    loader.build_and_register(reader=Mock(), transformer=None)

    mock_table_exists.assert_called_once_with(
        spark=mock_spark, table_full_name="reprocessing_records"
    )
    mock_spark.table.assert_called_once_with("reprocessing_records")


@patch("loader.loaders.merge_loader.StreamingTableBuilder.register_streaming_table")
@patch("loader.loaders.merge_loader.StreamingTableBuilder.register_view")
@patch("loader.loaders.merge_loader.StreamingTableBuilder.register_cdc_flow")
def test_merge_loader_passes_optional_cdc_parameters(
    mock_cdc, mock_view, mock_streaming
):
    """
    Verify optional CDC parameters (apply_as_truncates, except_column_list, scd_type)
    are passed through correctly when present in config.
    """
    mock_spark = MagicMock()
    config = PipelineConfig(
        table="test_table",
        spark=mock_spark,
        primary_keys=["id"],
        sequence_by=["ts"],
        loader="merge",
        apply_as_truncates="operation = 'TRUNCATE'",
        except_column_list=["_rescued_data", "_metadata"],
        stored_as_scd_type=2,
    )

    loader = MergeLoader(config)
    loader.build_and_register(reader=Mock(), transformer=None)

    call_kwargs = mock_cdc.call_args.kwargs
    assert call_kwargs["apply_as_truncates"] == "operation = 'TRUNCATE'"
    assert call_kwargs["except_column_list"] == ["_rescued_data", "_metadata"]
    assert call_kwargs["stored_as_scd_type"] == 2, "Should support SCD Type 2"


# =============================================================================
# Regression tests for the `sequence_by` column-order bug.
#
# Auto CDC compares a multi-column `sequence_by` as a struct, lexicographically.
# `last_modified_time` is wall-clock ingestion time stamped inside the view
# (current_timestamp). If it comes BEFORE the source event-time column,
# replays and late arrivals silently overwrite newer source data.
#
# These tests pin the contract: source columns dominate, `last_modified_time`
# is appended only as a deterministic tiebreaker.
#
# See: vault/data-eng/debug/auto-cdc-sequence-by-ordering.md
# =============================================================================


@patch("loader.loaders.merge_loader.StreamingTableBuilder.register_streaming_table")
@patch("loader.loaders.merge_loader.StreamingTableBuilder.register_view")
@patch("loader.loaders.merge_loader.StreamingTableBuilder.register_cdc_flow")
@patch("loader.loaders.merge_loader.StreamingTableBuilder.quarantine_merge_flow")
def test_sequence_by_source_column_dominates_for_silver(
    mock_quarantine, mock_cdc, mock_view, mock_streaming
):
    """Silver CDC flow must list source column FIRST, last_modified_time LAST."""
    mock_spark = MagicMock()
    config = PipelineConfig(
        table="users",
        spark=mock_spark,
        primary_keys=["id"],
        sequence_by=["updated_at"],
        loader="merge",
        metadata={"layer": "silver"},
        source_catalog="ctl_dev_silver",
        source_schema="chimeradb",
        target_catalog="ctl_dev_silver",
        target_schema="chimeradb",
    )

    MergeLoader(config).build_and_register(reader=Mock(), transformer=None)

    sequence_by = mock_cdc.call_args.kwargs["sequence_by"]
    assert sequence_by[0] == "updated_at", (
        f"Source event column must be first (dominant). Got: {sequence_by}"
    )
    assert sequence_by[-1] == "last_modified_time", (
        f"last_modified_time must be last (tiebreaker only). Got: {sequence_by}"
    )
    assert sequence_by == ["updated_at", "last_modified_time"]


@patch("loader.loaders.merge_loader.StreamingTableBuilder.register_streaming_table")
@patch("loader.loaders.merge_loader.StreamingTableBuilder.register_view")
@patch("loader.loaders.merge_loader.StreamingTableBuilder.register_cdc_flow")
def test_sequence_by_source_column_dominates_for_bronze(
    mock_cdc, mock_view, mock_streaming
):
    """Bronze CDC flow must also list source column FIRST."""
    mock_spark = MagicMock()
    config = PipelineConfig(
        table="follow_ups",
        spark=mock_spark,
        primary_keys=["id"],
        sequence_by=["updated_at"],
        loader="merge",
        metadata={"layer": "bronze"},
    )

    MergeLoader(config).build_and_register(reader=Mock(), transformer=None)

    sequence_by = mock_cdc.call_args.kwargs["sequence_by"]
    assert sequence_by[0] == "updated_at", (
        f"Bronze must also have source column first. Got: {sequence_by}"
    )
    assert sequence_by == ["updated_at", "last_modified_time"]


@patch("loader.loaders.merge_loader.StreamingTableBuilder.register_streaming_table")
@patch("loader.loaders.merge_loader.StreamingTableBuilder.register_view")
@patch("loader.loaders.merge_loader.StreamingTableBuilder.register_cdc_flow")
def test_sequence_by_preserves_multi_column_source_order(
    mock_cdc, mock_view, mock_streaming
):
    """Multi-column source sequence_by must keep its order, with last_modified_time appended."""
    mock_spark = MagicMock()
    config = PipelineConfig(
        table="events",
        spark=mock_spark,
        primary_keys=["event_id"],
        sequence_by=["event_time", "source_seq"],
        loader="merge",
        metadata={"layer": "bronze"},
    )

    MergeLoader(config).build_and_register(reader=Mock(), transformer=None)

    sequence_by = mock_cdc.call_args.kwargs["sequence_by"]
    assert sequence_by == ["event_time", "source_seq", "last_modified_time"], (
        "Source columns must keep declared order; last_modified_time appended at end. "
        f"Got: {sequence_by}"
    )


@patch("loader.loaders.merge_loader.StreamingTableBuilder.register_streaming_table")
@patch("loader.loaders.merge_loader.StreamingTableBuilder.register_view")
@patch("loader.loaders.merge_loader.StreamingTableBuilder.register_cdc_flow")
@patch(
    "loader.loaders.merge_loader.StreamingTableBuilder.register_reprocessing_ready_view"
)
@patch("loader.loaders.merge_loader.is_table_exist", return_value=True)
def test_sequence_by_source_column_dominates_for_replay_flow(
    mock_table_exists,
    mock_replay_view,
    mock_cdc,
    mock_view,
    mock_streaming,
):
    """The quarantine replay flow must also order source column first.

    This is the most important case: replays are EXACTLY when the bug fires —
    a row sat in quarantine for days, then gets re-emitted with today's
    last_modified_time. If last_modified_time dominated, the replayed (older)
    row would overwrite a newer source row in Silver.
    """
    mock_spark = MagicMock()
    # Make the reprocessing-staging existence path register the replay flow:
    # the loader checks `is_table_exist` (mocked True) and that the filtered
    # df is non-empty.
    mock_df = MagicMock()
    filtered_df = MagicMock()
    filtered_df.isEmpty.return_value = False
    mock_df.filter.return_value = filtered_df
    mock_spark.table.return_value = mock_df

    config = PipelineConfig(
        table="users",
        spark=mock_spark,
        primary_keys=["id"],
        sequence_by=["updated_at"],
        loader="merge",
        metadata={"layer": "bronze"},
        target_catalog="ctl_dev_bronze",
        target_schema="chimeradb",
    )

    MergeLoader(config).build_and_register(reader=Mock(), transformer=None)

    # Two CDC flows registered: replay flow first, then main bronze CDC flow.
    # Both must satisfy the ordering invariant.
    assert mock_cdc.call_count == 2, (
        f"Expected replay flow + main CDC flow. Got {mock_cdc.call_count} calls."
    )

    replay_call_kwargs = mock_cdc.call_args_list[0].kwargs
    assert replay_call_kwargs["flow_name"] == "users_replay_flow"
    assert replay_call_kwargs["sequence_by"] == ["updated_at", "last_modified_time"], (
        "Replay flow must put source column first — this is exactly the path "
        f"where the bug causes silent data loss. Got: {replay_call_kwargs['sequence_by']}"
    )
