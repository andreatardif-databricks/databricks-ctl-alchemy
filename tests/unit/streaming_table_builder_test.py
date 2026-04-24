"""
Unit tests for StreamingTableBuilder

All dp (pyspark.pipelines) calls are intercepted via unittest.mock.patch so
these tests run without a live DLT or Spark session.

Coverage:
  P0 – register_streaming_table: bronze expectation, silver quarantine + main,
       no-layer plain table creation
       register_cdc_flow: sequence_by fallback to load_ts, single col, struct
       register_view: None view_name raises ValueError
       quarantine_merge_flow: empty target/source raises ValueError
  P1 – full table name built from catalog.schema.table for silver
       quarantine table name derived correctly
       flow name sanitised (dots → underscores)
"""

from unittest.mock import MagicMock, patch

import pytest

from pipeline_framework.config.pipeline_config import PipelineConfig
from pipeline_framework.loader.streaming_table_builder import StreamingTableBuilder

_DP_PATH = "pipeline_framework.loader.streaming_table_builder.dp"
_COL_PATH = "pipeline_framework.loader.streaming_table_builder.col"
_STRUCT_PATH = "pipeline_framework.loader.streaming_table_builder.struct"


def _cfg(layer=None, table="orders", catalog="", schema="", props=None):
    """Helper: build a minimal PipelineConfig with optional layer metadata."""
    meta = {"layer": layer} if layer else {}
    return PipelineConfig(
        table=table,
        reader="json",
        loader="merge",
        target_catalog=catalog,
        target_schema=schema,
        table_properties=props or {},
        metadata=meta,
        primary_keys=["id"],
    )


# ── register_streaming_table ──────────────────────────────────────────────────


class TestRegisterStreamingTableBronze:
    def test_bronze_calls_create_streaming_table_once(self):
        cfg = _cfg(layer="bronze")
        with patch(_DP_PATH) as dp:
            StreamingTableBuilder.register_streaming_table(cfg)
            assert dp.create_streaming_table.call_count == 1

    def test_bronze_passes_expect_all_no_rescued_data(self):
        cfg = _cfg(layer="bronze")
        with patch(_DP_PATH) as dp:
            StreamingTableBuilder.register_streaming_table(cfg)
            _, kwargs = dp.create_streaming_table.call_args
            assert "expect_all" in kwargs
            assert "_rescued_data IS NULL" in kwargs["expect_all"].get(
                "no_rescued_data", ""
            )

    def test_bronze_table_name_is_config_table(self):
        cfg = _cfg(layer="bronze", table="calls")
        with patch(_DP_PATH) as dp:
            StreamingTableBuilder.register_streaming_table(cfg)
            _, kwargs = dp.create_streaming_table.call_args
            assert kwargs["name"] == "calls"

    def test_bronze_table_properties_forwarded(self):
        cfg = _cfg(layer="bronze", props={"delta.enableChangeDataFeed": "true"})
        with patch(_DP_PATH) as dp:
            StreamingTableBuilder.register_streaming_table(cfg)
            _, kwargs = dp.create_streaming_table.call_args
            assert kwargs["table_properties"] == {"delta.enableChangeDataFeed": "true"}


class TestRegisterStreamingTableSilver:
    def test_silver_calls_create_streaming_table_twice(self):
        """Silver needs two tables: quarantine and main."""
        cfg = _cfg(layer="silver")
        with patch(_DP_PATH) as dp:
            StreamingTableBuilder.register_streaming_table(cfg)
            assert dp.create_streaming_table.call_count == 2

    def test_silver_main_table_has_expect_all_or_drop(self):
        cfg = _cfg(layer="silver")
        with patch(_DP_PATH) as dp:
            StreamingTableBuilder.register_streaming_table(cfg)
            all_calls = dp.create_streaming_table.call_args_list
            # Main table is the second call (quarantine is first)
            main_call_kwargs = all_calls[1][1]
            assert "expect_all_or_drop" in main_call_kwargs
            assert "error_details IS NULL" in main_call_kwargs[
                "expect_all_or_drop"
            ].get("Cleaned", "")

    def test_silver_quarantine_name_suffix(self):
        cfg = _cfg(layer="silver", table="contacts")
        with patch(_DP_PATH) as dp:
            StreamingTableBuilder.register_streaming_table(cfg)
            quarantine_call_kwargs = dp.create_streaming_table.call_args_list[0][1]
            assert quarantine_call_kwargs["name"] == "contacts_quarantine"

    def test_silver_with_catalog_schema_uses_fqn(self):
        """Full table name is catalog.schema.table when catalog/schema provided."""
        cfg = _cfg(
            layer="silver",
            table="contacts",
            catalog="ctl_prod_silver",
            schema="chimeradb",
        )
        with patch(_DP_PATH) as dp:
            StreamingTableBuilder.register_streaming_table(cfg)
            all_calls = dp.create_streaming_table.call_args_list
            main_name = all_calls[1][1]["name"]
            assert main_name == "ctl_prod_silver.chimeradb.contacts"

    def test_silver_quarantine_with_catalog_schema_uses_fqn(self):
        cfg = _cfg(
            layer="silver",
            table="contacts",
            catalog="ctl_prod_silver",
            schema="chimeradb",
        )
        with patch(_DP_PATH) as dp:
            StreamingTableBuilder.register_streaming_table(cfg)
            quarantine_name = dp.create_streaming_table.call_args_list[0][1]["name"]
            assert quarantine_name == "ctl_prod_silver.chimeradb.contacts_quarantine"


class TestRegisterStreamingTableNoLayer:
    def test_no_layer_calls_create_streaming_table_once(self):
        cfg = _cfg(layer=None, table="raw_events")
        with patch(_DP_PATH) as dp:
            StreamingTableBuilder.register_streaming_table(cfg)
            assert dp.create_streaming_table.call_count == 1

    def test_no_layer_no_expectations(self):
        cfg = _cfg(layer=None, table="raw_events")
        with patch(_DP_PATH) as dp:
            StreamingTableBuilder.register_streaming_table(cfg)
            _, kwargs = dp.create_streaming_table.call_args
            assert "expect_all" not in kwargs
            assert "expect_all_or_drop" not in kwargs


# ── register_cdc_flow: sequence_by logic ──────────────────────────────────────


class TestRegisterCdcFlowSequenceBy:
    def test_empty_sequence_by_falls_back_to_load_ts(self):
        """When sequence_by is empty, col('load_ts') must be used as fallback."""
        with patch(_DP_PATH), patch(_COL_PATH) as mock_col:
            StreamingTableBuilder.register_cdc_flow(
                target="t", source="s", primary_keys=["id"], sequence_by=[]
            )
            mock_col.assert_any_call("load_ts")

    def test_single_sequence_by_uses_col(self):
        """Single-element list uses col(name) directly."""
        with patch(_DP_PATH), patch(_COL_PATH) as mock_col:
            StreamingTableBuilder.register_cdc_flow(
                target="t", source="s", primary_keys=["id"], sequence_by=["updated_at"]
            )
            mock_col.assert_any_call("updated_at")

    def test_multi_sequence_by_uses_struct(self):
        """Multi-element list wraps columns in struct()."""
        with (
            patch(_DP_PATH),
            patch(_COL_PATH) as mock_col,
            patch(_STRUCT_PATH) as mock_struct,
        ):
            StreamingTableBuilder.register_cdc_flow(
                target="t",
                source="s",
                primary_keys=["id"],
                sequence_by=["ts", "version"],
            )
            mock_col.assert_any_call("ts")
            mock_col.assert_any_call("version")
            mock_struct.assert_called_once()

    def test_cdc_calls_create_auto_cdc_flow(self):
        with patch(_DP_PATH) as dp:
            StreamingTableBuilder.register_cdc_flow(
                target="my_table", source="my_view", primary_keys=["id"], sequence_by=[]
            )
            dp.create_auto_cdc_flow.assert_called_once()

    def test_flow_name_defaults_to_table_cdc_flow(self):
        with patch(_DP_PATH) as dp:
            StreamingTableBuilder.register_cdc_flow(
                target="my_table", source="my_view", primary_keys=["id"], sequence_by=[]
            )
            kwargs = dp.create_auto_cdc_flow.call_args.kwargs
            assert kwargs["flow_name"] == "my_table_cdc_flow"

    def test_custom_flow_name_used_when_provided(self):
        with patch(_DP_PATH) as dp:
            StreamingTableBuilder.register_cdc_flow(
                target="t",
                source="s",
                primary_keys=["id"],
                sequence_by=[],
                flow_name="custom_flow",
            )
            kwargs = dp.create_auto_cdc_flow.call_args.kwargs
            assert kwargs["flow_name"] == "custom_flow"

    def test_non_bronze_layer_adds_cdf_columns_to_except_list(self):
        """For non-bronze layers, _change_type etc. must be in except_column_list."""
        with patch(_DP_PATH) as dp:
            StreamingTableBuilder.register_cdc_flow(
                target="t",
                source="s",
                primary_keys=["id"],
                sequence_by=[],
                layer="silver",
            )
            kwargs = dp.create_auto_cdc_flow.call_args.kwargs
            except_cols = kwargs["except_column_list"]
            assert "_change_type" in except_cols
            assert "_commit_version" in except_cols
            assert "_commit_timestamp" in except_cols

    def test_flow_name_derived_from_last_segment_of_fqn(self):
        """Flow name uses only the table portion of a catalog.schema.table FQN."""
        with patch(_DP_PATH) as dp:
            StreamingTableBuilder.register_cdc_flow(
                target="ctl.silver.orders",
                source="s",
                primary_keys=["id"],
                sequence_by=[],
            )
            kwargs = dp.create_auto_cdc_flow.call_args.kwargs
            assert kwargs["flow_name"] == "orders_cdc_flow"


# ── register_view ────────────────────────────────────────────────────────────


class TestRegisterView:
    def test_none_view_name_raises_value_error(self):
        cfg = _cfg()
        reader = MagicMock()
        with pytest.raises(ValueError, match="view_name cannot be None"):
            StreamingTableBuilder.register_view(cfg, reader, view_name=None)

    def test_valid_view_name_registers_dp_view(self):
        cfg = _cfg()
        reader = MagicMock()
        with patch(_DP_PATH) as dp:
            StreamingTableBuilder.register_view(cfg, reader, view_name="my_view")
            dp.view.assert_called_once_with(name="my_view")


# ── quarantine_merge_flow ─────────────────────────────────────────────────────


class TestQuarantineMergeFlow:
    def test_empty_target_raises(self):
        cfg = _cfg()
        with pytest.raises(ValueError, match="cannot be empty"):
            StreamingTableBuilder.quarantine_merge_flow(
                target="", source="some_view", config=cfg
            )

    def test_empty_source_raises(self):
        cfg = _cfg()
        with pytest.raises(ValueError, match="cannot be empty"):
            StreamingTableBuilder.quarantine_merge_flow(
                target="some_table", source="", config=cfg
            )
