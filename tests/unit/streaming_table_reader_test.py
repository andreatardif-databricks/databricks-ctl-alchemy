"""
Unit tests for StreamingTableReader

Coverage:
  P0 – init attributes, standard vs CDF read path selection
  P1 – error_details / recovery_status / last_modified_time columns added
       source_path propagated from config
"""

from unittest.mock import MagicMock

import pytest

from pipeline_framework.reader.readers.streaming_table_reader import (
    StreamingTableReader,
)


@pytest.fixture()
def mock_config():
    """Config mock with sensible defaults for reader tests."""
    cfg = MagicMock()
    cfg.source_path = "ctl_dev_bronze.chimeradb.orders"
    cfg.read_change_feed = False
    return cfg


@pytest.fixture()
def mock_df():
    """A mock DataFrame that chains .withColumn() calls."""
    df = MagicMock()
    df.withColumn.return_value = df
    return df


# ── P0: initialisation ────────────────────────────────────────────────────────


class TestStreamingTableReaderInit:
    def test_config_stored(self, mock_config):
        reader = StreamingTableReader(mock_config)
        assert reader.config is mock_config

    def test_source_path_copied_from_config(self, mock_config):
        mock_config.source_path = "cat.schema.my_table"
        reader = StreamingTableReader(mock_config)
        assert reader.source_path == "cat.schema.my_table"

    def test_source_path_empty_string(self, mock_config):
        mock_config.source_path = ""
        reader = StreamingTableReader(mock_config)
        assert reader.source_path == ""


# ── P0: read path selection ────────────────────────────────────────────────────


class TestStreamingTableReaderReadPath:
    def test_standard_read_uses_readstream_table(self, mock_config, mock_df):
        """When read_change_feed=False, reads via spark.readStream.table()."""
        mock_config.read_change_feed = False
        mock_config.spark.readStream.table.return_value = mock_df

        reader = StreamingTableReader(mock_config)
        reader.read()

        mock_config.spark.readStream.table.assert_called_once_with(
            mock_config.source_path
        )

    def test_cdf_read_uses_readstream_format_delta(self, mock_config, mock_df):
        """When read_change_feed=True, reads via readStream.format('delta')."""
        mock_config.read_change_feed = True
        mock_config.spark.readStream.format.return_value.option.return_value.table.return_value = mock_df

        reader = StreamingTableReader(mock_config)
        reader.read()

        mock_config.spark.readStream.format.assert_called_once_with("delta")

    def test_cdf_sets_read_change_feed_option(self, mock_config, mock_df):
        """CDF read must pass readChangeFeed=true as an option."""
        mock_config.read_change_feed = True
        chain = mock_config.spark.readStream.format.return_value
        chain.option.return_value.table.return_value = mock_df

        reader = StreamingTableReader(mock_config)
        reader.read()

        chain.option.assert_called_with("readChangeFeed", "true")


# ── P1: schema additions ───────────────────────────────────────────────────────


class TestStreamingTableReaderSchemaAdditions:
    def test_error_details_column_added(self, mock_config, mock_df):
        """read() must add an error_details column to the returned DataFrame."""
        mock_config.read_change_feed = False
        mock_config.spark.readStream.table.return_value = mock_df

        reader = StreamingTableReader(mock_config)
        reader.read()

        column_names = [c[0][0] for c in mock_df.withColumn.call_args_list]
        assert "error_details" in column_names

    def test_recovery_status_column_added(self, mock_config, mock_df):
        """read() must add a recovery_status column."""
        mock_config.read_change_feed = False
        mock_config.spark.readStream.table.return_value = mock_df

        reader = StreamingTableReader(mock_config)
        reader.read()

        column_names = [c[0][0] for c in mock_df.withColumn.call_args_list]
        assert "recovery_status" in column_names

    def test_last_modified_time_column_added(self, mock_config, mock_df):
        """read() must add a last_modified_time column."""
        mock_config.read_change_feed = False
        mock_config.spark.readStream.table.return_value = mock_df

        reader = StreamingTableReader(mock_config)
        reader.read()

        column_names = [c[0][0] for c in mock_df.withColumn.call_args_list]
        assert "last_modified_time" in column_names
