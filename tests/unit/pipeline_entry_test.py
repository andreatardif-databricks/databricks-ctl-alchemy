"""
Unit tests for pipeline_entry.py configuration building

These tests now use PipelineConfig.from_unified_yaml() directly,
which is the recommended approach after deprecation of helper functions.
"""

import sys
import tempfile
from pathlib import Path
from unittest.mock import Mock

# Add src directory to path for imports
sys.path.insert(0, str(Path(__file__).parent.parent.parent / "src"))


# Mock Databricks-specific imports before importing pipeline_entry
sys.modules["pyspark.pipelines"] = Mock()
sys.modules["databricks.sdk.core"] = Mock()

from pipeline_framework.config.pipeline_config import PipelineConfig


class TestPipelineConfigBuildingFromUnifiedYaml:
    """Test PipelineConfig building from unified YAML (replaces old build_table_config tests)"""

    def test_layer_config_does_not_override_identity(self):
        """Test that layer-specific config cannot override identity/primary_keys"""
        yaml_content = """
layer_defaults:
  bronze:
    reader: json
    loader: merge

tables:
  - table: test_table
    identity: [id]
    bronze:
      primary_keys: [wrong_key]  # This should not override
"""
        with tempfile.NamedTemporaryFile(mode="w", suffix=".yml", delete=False) as f:
            f.write(yaml_content)
            temp_path = f.name

        try:
            config = PipelineConfig.from_unified_yaml(
                yaml_path=temp_path,
                table_name="test_table",
                layer="bronze",
                affiliate_suffix="test",
            )

            # Should still have the original identity, not the override attempt
            assert config.primary_keys == ["id"]
        finally:
            Path(temp_path).unlink()

    def test_merge_loader_has_primary_keys(self):
        """Test that merge loader always has primary_keys set"""
        yaml_content = """
layer_defaults:
  silver:
    reader: streaming_table
    loader: merge
    source_catalog: ctl_dev_bronze
    source_schema: chimeradb
    identity: [id]
    transformers:
      - load_timestamp

tables:
  - table: callers
    sequence_by: enqueue_time
    silver:
      transformers_extend:
        - type_cast
      type_cast:
        enqueue_time: timestamp
"""
        with tempfile.NamedTemporaryFile(mode="w", suffix=".yml", delete=False) as f:
            f.write(yaml_content)
            temp_path = f.name

        try:
            config = PipelineConfig.from_unified_yaml(
                yaml_path=temp_path,
                table_name="callers",
                layer="silver",
                affiliate_suffix="test",
            )

            # Critical assertion: merge loader must have primary_keys
            assert config.loader == "merge"
            assert config.primary_keys, "Merge loader requires primary_keys"
            assert len(config.primary_keys) > 0, "primary_keys cannot be empty"
        finally:
            Path(temp_path).unlink()


class TestMultiTableConfigs:
    """Test multi-table config building from unified YAML (replaces old create_table_configs tests)"""

    def test_full_config_with_defaults(self):
        """Test parsing full config with layer defaults"""
        yaml_content = """
layer_defaults:
  bronze:
    reader: json
    loader: merge
    source_prefix: s3://test/
    identity: [id]
    transformers:
      - load_timestamp
  silver:
    reader: streaming_table
    loader: merge
    source_catalog: ctl_dev_bronze
    source_schema: chimeradb
    identity: [id]
    transformers:
      - load_timestamp

tables:
  - table: callers
    sequence_by: enqueue_time
    bronze: {}
    silver:
      transformers_extend:
        - type_cast
      type_cast:
        enqueue_time: timestamp
  - table: counselors
    bronze: {}
    silver: {}
"""
        with tempfile.NamedTemporaryFile(mode="w", suffix=".yml", delete=False) as f:
            f.write(yaml_content)
            temp_path = f.name

        try:
            # Build configs for both tables and both layers
            bronze_callers = PipelineConfig.from_unified_yaml(
                yaml_path=temp_path,
                table_name="callers",
                layer="bronze",
                affiliate_suffix="test",
            )
            bronze_counselors = PipelineConfig.from_unified_yaml(
                yaml_path=temp_path,
                table_name="counselors",
                layer="bronze",
                affiliate_suffix="test",
            )
            silver_callers = PipelineConfig.from_unified_yaml(
                yaml_path=temp_path,
                table_name="callers",
                layer="silver",
                affiliate_suffix="test",
            )
            silver_counselors = PipelineConfig.from_unified_yaml(
                yaml_path=temp_path,
                table_name="counselors",
                layer="silver",
                affiliate_suffix="test",
            )

            # All configs should have primary_keys from defaults
            for config in [
                bronze_callers,
                bronze_counselors,
                silver_callers,
                silver_counselors,
            ]:
                assert config.primary_keys == ["id"], (
                    f"Missing primary_keys in {config.table}"
                )

            # Silver callers should have extended transformers
            assert "type_cast" in silver_callers.transformers
            assert "load_timestamp" in silver_callers.transformers
        finally:
            Path(temp_path).unlink()

    def test_append_loader_no_primary_keys_required(self):
        """Test that append loader works without identity/primary_keys"""
        yaml_content = """
layer_defaults:
  bronze:
    reader: json
    loader: merge
    identity: [id]  # Default has identity

tables:
  - table: raw_json
    bronze:
      loader: append
      reader: json
      identity: []  # Explicitly empty for append
      otherproperties:
        json:
          options:
            multiLine: true
"""
        with tempfile.NamedTemporaryFile(mode="w", suffix=".yml", delete=False) as f:
            f.write(yaml_content)
            temp_path = f.name

        try:
            config = PipelineConfig.from_unified_yaml(
                yaml_path=temp_path,
                table_name="raw_json",
                layer="bronze",
                affiliate_suffix="test",
            )

            # Should use the explicit empty identity from config, not defaults
            assert config.primary_keys == []
            assert config.loader == "append"
        finally:
            Path(temp_path).unlink()


# =============================================================================
# main() entry-point tests
# =============================================================================


import sys
from unittest.mock import MagicMock, patch

# pipeline_entry transitively imports utils.datadog_event_hook, which calls
# SparkSession.builder.getOrCreate() at module level.  Pre-empt it before
# pipeline_entry is imported so no Spark session is ever attempted.
sys.modules.setdefault("pyspark.pipelines", MagicMock())
sys.modules.setdefault("databricks.sdk.core", MagicMock())
sys.modules.setdefault(
    "utils.datadog_event_hook", MagicMock(name="utils.datadog_event_hook")
)

from pipeline_framework.pipeline_entry import main  # noqa: E402

_ENTRY_MOD = "pipeline_framework.pipeline_entry"

SINGLE_TABLE_YAML = """
layer_defaults:
  bronze:
    reader: json
    loader: append
    source_prefix: s3://bucket/
    identity: [id]
    transformers: [load_timestamp]
tables:
  - table: callers
    bronze: {}
"""

THREE_TABLE_YAML = """
layer_defaults:
  bronze:
    reader: json
    loader: append
    source_prefix: s3://bucket/
    identity: [id]
    transformers: [load_timestamp]
tables:
  - table: callers
    bronze: {}
  - table: counselors
    bronze: {}
  - table: sessions
    bronze: {}
"""


def _mock_spark():
    """Returns a MagicMock that satisfies spark.conf.get() calls in main()."""
    spark = MagicMock()
    spark.conf.get.return_value = ""
    return spark


class TestMainEntryPoint:
    def test_single_table_runs_coordinator_once(self, tmp_path):
        """main() with 1 table must call StreamingPipelineCoordinator exactly once."""
        p = tmp_path / "tables.yml"
        p.write_text(SINGLE_TABLE_YAML)

        with patch(f"{_ENTRY_MOD}.StreamingPipelineCoordinator") as mock_coord:
            mock_coord.return_value.run.return_value = MagicMock()
            main(str(p), layer="bronze", affiliate_suffix="", spark=_mock_spark())

        assert mock_coord.call_count == 1
        mock_coord.return_value.run.assert_called_once()

    def test_three_tables_runs_coordinator_three_times(self, tmp_path):
        """main() iterates all tables — coordinator must be instantiated per table."""
        p = tmp_path / "tables.yml"
        p.write_text(THREE_TABLE_YAML)

        with patch(f"{_ENTRY_MOD}.StreamingPipelineCoordinator") as mock_coord:
            mock_coord.return_value.run.return_value = MagicMock()
            main(str(p), layer="bronze", affiliate_suffix="", spark=_mock_spark())

        assert mock_coord.call_count == 3
        assert mock_coord.return_value.run.call_count == 3

    def test_empty_tables_list_no_coordinator_calls(self, tmp_path):
        """main() with an empty tables list must not instantiate the coordinator."""
        p = tmp_path / "tables.yml"
        p.write_text("layer_defaults:\n  bronze: {}\ntables: []\n")

        with patch(f"{_ENTRY_MOD}.StreamingPipelineCoordinator") as mock_coord:
            main(str(p), layer="bronze", affiliate_suffix="", spark=_mock_spark())

        mock_coord.assert_not_called()

    def test_propagates_layer_to_pipeline_config(self, tmp_path):
        """main() must forward the layer argument to PipelineConfig.from_unified_yaml()."""
        p = tmp_path / "tables.yml"
        p.write_text(SINGLE_TABLE_YAML)

        with (
            patch(f"{_ENTRY_MOD}.PipelineConfig") as mock_pc,
            patch(f"{_ENTRY_MOD}.StreamingPipelineCoordinator"),
        ):
            mock_pc.from_unified_yaml.return_value = MagicMock(
                table="callers", transformers=[], primary_keys=["id"]
            )
            main(str(p), layer="silver", affiliate_suffix="", spark=_mock_spark())

        call_kwargs = mock_pc.from_unified_yaml.call_args.kwargs
        assert call_kwargs["layer"] == "silver"

    def test_propagates_user_prefix_to_pipeline_config(self, tmp_path):
        """main() must forward user_prefix to PipelineConfig.from_unified_yaml()."""
        p = tmp_path / "tables.yml"
        p.write_text(SINGLE_TABLE_YAML)

        with (
            patch(f"{_ENTRY_MOD}.PipelineConfig") as mock_pc,
            patch(f"{_ENTRY_MOD}.StreamingPipelineCoordinator"),
        ):
            mock_pc.from_unified_yaml.return_value = MagicMock(
                table="callers", transformers=[], primary_keys=["id"]
            )
            main(
                str(p),
                layer="bronze",
                affiliate_suffix="",
                user_prefix="john_",
                spark=_mock_spark(),
            )

        call_kwargs = mock_pc.from_unified_yaml.call_args.kwargs
        assert call_kwargs["user_prefix"] == "john_"
