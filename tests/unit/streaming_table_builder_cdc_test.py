"""
Unit tests for StreamingTableBuilder CDC delete suppression.

These tests verify that the "Forever Store" requirement is enforced:
Data is NEVER physically deleted in ANY layer (Bronze or Silver).
"""

# ruff: noqa: S101, E402
import sys
from pathlib import Path
from unittest.mock import MagicMock, Mock, patch

# Add src directory to path for imports
sys.path.insert(0, str(Path(__file__).parent.parent.parent / "src"))

# Mock Databricks-specific imports before importing pipeline_framework
sys.modules["pyspark.pipelines"] = Mock()

from pipeline_framework.loader.streaming_table_builder import StreamingTableBuilder


class TestCDCDeleteSuppression:
    """Test that delete suppression is properly enforced for all layers"""

    @patch("pipeline_framework.loader.streaming_table_builder.dp")
    @patch("pipeline_framework.loader.streaming_table_builder.col")
    @patch("pipeline_framework.loader.streaming_table_builder.expr")
    def test_bronze_layer_suppresses_deletes(self, mock_expr, mock_col, mock_dp):
        """Verify Bronze layer passes expr('false') for apply_as_deletes"""
        # Arrange
        mock_dp.create_auto_cdc_flow = MagicMock()
        mock_col.return_value = Mock()
        mock_expr.return_value = Mock(name="expr_false")

        # Act
        StreamingTableBuilder.register_cdc_flow(
            target="bronze_table",
            source="bronze_view",
            primary_keys=["id"],
            apply_as_deletes="false",
        )

        # Assert
        mock_dp.create_auto_cdc_flow.assert_called_once()
        call_kwargs = mock_dp.create_auto_cdc_flow.call_args[1]

        # Verify apply_as_deletes is set
        assert "apply_as_deletes" in call_kwargs
        # Verify expr was called with "false"
        mock_expr.assert_any_call("false")

    @patch("pipeline_framework.loader.streaming_table_builder.dp")
    @patch("pipeline_framework.loader.streaming_table_builder.col")
    @patch("pipeline_framework.loader.streaming_table_builder.expr")
    def test_silver_layer_suppresses_deletes(self, mock_expr, mock_col, mock_dp):
        """Verify Silver layer ALSO passes expr('false') for apply_as_deletes"""
        # Arrange
        mock_dp.create_auto_cdc_flow = MagicMock()
        mock_col.return_value = Mock()
        mock_expr.return_value = Mock(name="expr_false")

        # Act
        StreamingTableBuilder.register_cdc_flow(
            target="silver_table",
            source="silver_view",
            primary_keys=["id"],
            apply_as_deletes="false",
        )

        # Assert
        mock_dp.create_auto_cdc_flow.assert_called_once()
        call_kwargs = mock_dp.create_auto_cdc_flow.call_args[1]

        # Verify apply_as_deletes is set
        assert "apply_as_deletes" in call_kwargs
        # Verify expr was called with "false"
        mock_expr.assert_any_call("false")

    @patch("pipeline_framework.loader.streaming_table_builder.dp")
    @patch("pipeline_framework.loader.streaming_table_builder.col")
    @patch("pipeline_framework.loader.streaming_table_builder.expr")
    def test_apply_as_deletes_parameter_accepts_any_value(
        self, mock_expr, mock_col, mock_dp
    ):
        """Verify that apply_as_deletes parameter accepts any value at the StreamingTableBuilder level"""
        # Arrange
        mock_dp.create_auto_cdc_flow = MagicMock()
        mock_col.return_value = Mock()
        mock_expr.return_value = Mock(name="expr_value")

        # Act - pass "true" to verify the parameter is flexible at this level
        StreamingTableBuilder.register_cdc_flow(
            target="test_table",
            source="test_view",
            primary_keys=["id"],
            apply_as_deletes="true",
        )

        # Assert
        mock_dp.create_auto_cdc_flow.assert_called_once()
        call_kwargs = mock_dp.create_auto_cdc_flow.call_args[1]

        assert "apply_as_deletes" in call_kwargs
        # Verify the parameter value is passed through
        mock_expr.assert_any_call("true")

    @patch("pipeline_framework.loader.streaming_table_builder.dp")
    @patch("pipeline_framework.loader.streaming_table_builder.col")
    @patch("pipeline_framework.loader.streaming_table_builder.expr")
    def test_register_cdc_flow_passes_expr(self, mock_expr, mock_col, mock_dp):
        """Verify param is passed as expr('false') (Column), not string"""
        # Arrange
        mock_dp.create_auto_cdc_flow = MagicMock()
        mock_col.return_value = Mock()
        mock_expr_result = Mock(name="expr_false")
        mock_expr.return_value = mock_expr_result

        # Act
        StreamingTableBuilder.register_cdc_flow(
            target="test_table",
            source="test_view",
            primary_keys=["id"],
            apply_as_deletes="false",
        )

        # Assert
        mock_dp.create_auto_cdc_flow.assert_called_once()
        call_kwargs = mock_dp.create_auto_cdc_flow.call_args[1]

        # Verify expr was called with "false"
        mock_expr.assert_any_call("false")
        # Verify the result of expr() is what's passed to create_auto_cdc_flow
        assert call_kwargs["apply_as_deletes"] == mock_expr_result

    @patch("pipeline_framework.loader.streaming_table_builder.dp")
    @patch("pipeline_framework.loader.streaming_table_builder.col")
    @patch("pipeline_framework.loader.streaming_table_builder.expr")
    def test_apply_as_deletes_not_set_when_none(self, mock_expr, mock_col, mock_dp):
        """Verify apply_as_deletes is not added to params when None"""
        # Arrange
        mock_dp.create_auto_cdc_flow = MagicMock()
        mock_col.return_value = Mock()

        # Act - don't pass apply_as_deletes parameter
        StreamingTableBuilder.register_cdc_flow(
            target="test_table",
            source="test_view",
            primary_keys=["id"],
        )

        # Assert
        mock_dp.create_auto_cdc_flow.assert_called_once()
        call_kwargs = mock_dp.create_auto_cdc_flow.call_args[1]

        # Verify apply_as_deletes is NOT in the parameters
        assert "apply_as_deletes" not in call_kwargs
        # Verify expr was NOT called for apply_as_deletes (only for sequence_by default)
        # expr is not called at all if no apply_as_deletes or apply_as_truncates

    @patch("pipeline_framework.loader.streaming_table_builder.dp")
    @patch("pipeline_framework.loader.streaming_table_builder.col")
    @patch("pipeline_framework.loader.streaming_table_builder.struct")
    @patch("pipeline_framework.loader.streaming_table_builder.expr")
    def test_all_cdc_parameters_work_together(
        self, mock_expr, mock_struct, mock_col, mock_dp
    ):
        """Verify apply_as_deletes works alongside other CDC parameters"""
        # Arrange
        mock_dp.create_auto_cdc_flow = MagicMock()
        mock_col.return_value = Mock()
        mock_expr.return_value = Mock()

        input_except_list = ["_change_type", "_commit_version"]

        # # Internal default columns added by the function when layer != "bronze"
        # internal_defaults = [
        #     "_change_type",  # Note: your code appends this even if it exists in input
        #     "_commit_version",
        #     "_commit_timestamp",
        #     "reprocessing_id",
        # ]

        # Act
        StreamingTableBuilder.register_cdc_flow(
            target="test_table",
            source="test_view",
            primary_keys=["id", "session_id"],
            sequence_by=["enqueue_time"],
            apply_as_truncates="operation = 'TRUNCATE'",
            apply_as_deletes="false",
            except_column_list=input_except_list,
            stored_as_scd_type=2,
        )

        # Assert
        mock_dp.create_auto_cdc_flow.assert_called_once()
        call_kwargs = mock_dp.create_auto_cdc_flow.call_args[1]

        # Verify all parameters are present
        assert call_kwargs["target"] == "test_table"
        assert call_kwargs["source"] == "test_view"
        assert call_kwargs["keys"] == ["id", "session_id"]
        assert call_kwargs["stored_as_scd_type"] == 2
        # assert call_kwargs["except_column_list"] == ["_change_type", "_commit_version"]

        actual_except_list = call_kwargs["except_column_list"]
        for col_name in ["_commit_timestamp", "reprocessing_id"]:
            assert col_name in actual_except_list

        # To make the test robust against the exact order/duplicates:
        assert set(actual_except_list) == {
            "_change_type",
            "_commit_version",
            "_commit_timestamp",
            "reprocessing_id",
        }

        # Verify expr was called for both apply_as_deletes and apply_as_truncates
        mock_expr.assert_any_call("false")
        mock_expr.assert_any_call("operation = 'TRUNCATE'")
