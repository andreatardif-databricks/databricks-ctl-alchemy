"""
Unit tests for StreamingTableBuilder.
"""

import pytest
from unittest.mock import Mock, MagicMock, patch, call
from pyspark.sql.functions import col, expr, struct

from hermes.pipeline_framework.loader.streaming_table_builder import StreamingTableBuilder


def test_register_streaming_table_bronze_creates_single_table_no_constraint():
    """Test that bronze layer creates only one table with no data quality constraints."""
    builder = StreamingTableBuilder()
    
    with patch("hermes.pipeline_framework.loader.streaming_table_builder.dlt") as mock_dlt:
        mock_table = MagicMock()
        mock_dlt.create_streaming_table.return_value = mock_table
        
        result = builder.register_streaming_table(
            name="bronze_users",
            df=Mock(),
            layer="bronze",
            comment="Bronze users table"
        )
        
        # Verify create_streaming_table was called once
        mock_dlt.create_streaming_table.assert_called_once()
        
        # Verify no expect_all_or_drop constraint was passed
        call_kwargs = mock_dlt.create_streaming_table.call_args[1]
        assert "expect_all_or_drop" not in call_kwargs
        
        # Verify single table returned (not tuple)
        assert result == mock_table


def test_register_streaming_table_silver_creates_main_and_quarantine():
    """Test that silver layer creates both main table and quarantine table."""
    builder = StreamingTableBuilder()
    
    with patch("hermes.pipeline_framework.loader.streaming_table_builder.dlt") as mock_dlt:
        mock_main_table = MagicMock()
        mock_quarantine_table = MagicMock()
        mock_dlt.create_streaming_table.side_effect = [mock_main_table, mock_quarantine_table]
        
        result = builder.register_streaming_table(
            name="silver_users",
            df=Mock(),
            layer="silver",
            comment="Silver users table"
        )
        
        # Verify create_streaming_table was called twice
        assert mock_dlt.create_streaming_table.call_count == 2
        
        # Verify first call has expect_all_or_drop constraint
        first_call_kwargs = mock_dlt.create_streaming_table.call_args_list[0][1]
        assert "expect_all_or_drop" in first_call_kwargs
        assert first_call_kwargs["expect_all_or_drop"] == {"Cleaned": "error_details IS NULL"}
        
        # Verify second call is for quarantine table
        second_call_kwargs = mock_dlt.create_streaming_table.call_args_list[1][1]
        assert second_call_kwargs["name"] == "silver_users_quarantine"
        
        # Verify both tables returned as tuple
        assert result == (mock_main_table, mock_quarantine_table)


def test_register_streaming_table_3_part_name_with_catalog_schema():
    """Test that 3-part table names (catalog.schema.table) are passed correctly."""
    builder = StreamingTableBuilder()
    
    with patch("hermes.pipeline_framework.loader.streaming_table_builder.dlt") as mock_dlt:
        builder.register_streaming_table(
            name="ctl_dev_bronze.hermes.users",
            df=Mock(),
            layer="bronze"
        )
        
        # Verify name was passed as-is
        call_kwargs = mock_dlt.create_streaming_table.call_args[1]
        assert call_kwargs["name"] == "ctl_dev_bronze.hermes.users"


def test_register_cdc_flow_single_sequence_by_uses_col():
    """Test that single sequence_by column uses col() directly."""
    builder = StreamingTableBuilder()
    
    with patch("hermes.pipeline_framework.loader.streaming_table_builder.dlt") as mock_dlt:
        with patch("hermes.pipeline_framework.loader.streaming_table_builder.col") as mock_col:
            mock_col.return_value = Mock()
            
            builder.register_cdc_flow(
                target="target_table",
                source="source_table",
                keys=["user_id"],
                sequence_by=["updated_at"]
            )
            
            # Verify col() was called with the single sequence column
            mock_col.assert_called_with("updated_at")
            
            # Verify apply_changes was called
            mock_dlt.apply_changes.assert_called_once()


def test_register_cdc_flow_multiple_sequence_by_uses_struct():
    """Test that multiple sequence_by columns uses struct()."""
    builder = StreamingTableBuilder()
    
    with patch("hermes.pipeline_framework.loader.streaming_table_builder.dlt") as mock_dlt:
        with patch("hermes.pipeline_framework.loader.streaming_table_builder.struct") as mock_struct:
            with patch("hermes.pipeline_framework.loader.streaming_table_builder.col") as mock_col:
                mock_col.return_value = Mock()
                mock_struct.return_value = Mock()
                
                builder.register_cdc_flow(
                    target="target_table",
                    source="source_table",
                    keys=["id"],
                    sequence_by=["updated_at", "version"]
                )
                
                # Verify struct() was called (for multiple columns)
                mock_struct.assert_called_once()
                
                # Verify col() was called for each sequence_by column
                assert mock_col.call_count == 2


def test_register_cdc_flow_no_sequence_by_falls_back_to_load_ts():
    """Test that empty/None sequence_by falls back to col('load_ts')."""
    builder = StreamingTableBuilder()
    
    with patch("hermes.pipeline_framework.loader.streaming_table_builder.dlt") as mock_dlt:
        with patch("hermes.pipeline_framework.loader.streaming_table_builder.col") as mock_col:
            mock_col.return_value = Mock()
            
            # Test with None
            builder.register_cdc_flow(
                target="target_table",
                source="source_table",
                keys=["id"],
                sequence_by=None
            )
            
            # Verify col("load_ts") was called
            mock_col.assert_called_with("load_ts")
            
            mock_col.reset_mock()
            
            # Test with empty list
            builder.register_cdc_flow(
                target="target_table",
                source="source_table",
                keys=["id"],
                sequence_by=[]
            )
            
            # Verify col("load_ts") was called again
            mock_col.assert_called_with("load_ts")


def test_register_cdc_flow_apply_as_truncates_wraps_in_expr():
    """Test that apply_as_truncates strings are wrapped in expr()."""
    builder = StreamingTableBuilder()
    
    with patch("hermes.pipeline_framework.loader.streaming_table_builder.dlt") as mock_dlt:
        with patch("hermes.pipeline_framework.loader.streaming_table_builder.expr") as mock_expr:
            with patch("hermes.pipeline_framework.loader.streaming_table_builder.col") as mock_col:
                mock_col.return_value = Mock()
                mock_expr.return_value = Mock()
                
                builder.register_cdc_flow(
                    target="target",
                    source="source",
                    keys=["id"],
                    sequence_by=["ts"],
                    apply_as_truncates=["op = 'TRUNCATE'", "op = 'DROP'"]
                )
                
                # Verify expr() was called for each truncate condition
                assert mock_expr.call_count == 2
                mock_expr.assert_any_call("op = 'TRUNCATE'")
                mock_expr.assert_any_call("op = 'DROP'")


def test_register_view_raises_value_error_when_view_name_none():
    """Test that register_view raises ValueError when name is None or empty."""
    builder = StreamingTableBuilder()
    
    with pytest.raises(ValueError, match="View name and query cannot be None"):
        builder.register_view(name=None, query="SELECT * FROM table")
    
    with pytest.raises(ValueError, match="View name and query cannot be None"):
        builder.register_view(name="", query="SELECT * FROM table")
    
    with pytest.raises(ValueError, match="View name and query cannot be None"):
        builder.register_view(name="my_view", query=None)


def test_quarantine_append_flow_raises_on_empty_target_or_source():
    """Test that quarantine_append_flow raises ValueError for empty target/source."""
    builder = StreamingTableBuilder()
    
    with pytest.raises(ValueError, match="Target and source table names cannot be empty"):
        builder.quarantine_append_flow(target="", source="source_table")
    
    with pytest.raises(ValueError, match="Target and source table names cannot be empty"):
        builder.quarantine_append_flow(target="target_table", source="")


def test_quarantine_append_flow_flow_name_sanitized():
    """Test that flow name is sanitized (non-alphanumeric replaced with underscores)."""
    builder = StreamingTableBuilder()
    
    with patch("hermes.pipeline_framework.loader.streaming_table_builder.dlt") as mock_dlt:
        with patch("hermes.pipeline_framework.loader.streaming_table_builder.expr") as mock_expr:
            mock_expr.return_value = Mock()
            
            # Mock append_flow decorator
            def mock_append_flow(target, name):
                def decorator(func):
                    func._target = target
                    func._name = name
                    return func
                return decorator
            
            mock_dlt.append_flow = mock_append_flow
            mock_dlt.read.return_value = MagicMock(withColumn=MagicMock())
            
            # Call with flow name containing dots and dashes
            result = builder.quarantine_append_flow(
                target="quarantine_table",
                source="source_table",
                flow_name="hermes.silver.users-quarantine"
            )
            
            # Verify flow name was sanitized (dots and dashes → underscores)
            assert result._name == "hermes_silver_users_quarantine"


def test_quarantine_append_flow_adds_recovery_status_pending():
    """Test that quarantine_append_flow adds recovery_status='PENDING' column."""
    builder = StreamingTableBuilder()
    
    with patch("hermes.pipeline_framework.loader.streaming_table_builder.dlt") as mock_dlt:
        with patch("hermes.pipeline_framework.loader.streaming_table_builder.expr") as mock_expr:
            mock_expr.return_value = Mock()
            
            # Track withColumn calls
            with_column_calls = []
            
            def mock_with_column(col_name, col_expr):
                with_column_calls.append((col_name, col_expr))
                return MagicMock()
            
            mock_read_df = MagicMock(withColumn=mock_with_column)
            mock_dlt.read.return_value = mock_read_df
            
            # Mock append_flow decorator
            def mock_append_flow(target, name):
                def decorator(func):
                    # Execute the decorated function to trigger withColumn
                    func()
                    func._target = target
                    func._name = name
                    return func
                return decorator
            
            mock_dlt.append_flow = mock_append_flow
            
            # Call quarantine_append_flow
            builder.quarantine_append_flow(
                target="quarantine_table",
                source="source_table"
            )
            
            # Verify withColumn was called with "recovery_status"
            assert len(with_column_calls) == 1
            assert with_column_calls[0][0] == "recovery_status"
            
            # Verify expr("'PENDING'") was called
            mock_expr.assert_called_with("'PENDING'")
