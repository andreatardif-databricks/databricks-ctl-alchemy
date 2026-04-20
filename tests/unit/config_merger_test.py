"""
Unit tests for ConfigMerger
"""

import sys
from pathlib import Path
from unittest.mock import Mock

# Add src directory to path for imports
sys.path.insert(0, str(Path(__file__).parent.parent.parent / "src"))

# Mock Databricks-specific imports before importing
sys.modules["pyspark.pipelines"] = Mock()
sys.modules["databricks.sdk.core"] = Mock()

from pipeline_framework.config.config_merger import ConfigMerger


class TestConfigMerger:
    """Test ConfigMerger class"""

    def test_merge_with_defaults_basic(self):
        """Test basic merging with defaults"""
        merger = ConfigMerger()
        layer_defaults = {"reader": "json", "loader": "merge"}
        layer_config = {"loader": "append"}

        result = merger.merge_with_defaults(layer_config, layer_defaults)

        assert result["reader"] == "json"
        assert result["loader"] == "append"  # Override

    def test_merge_with_defaults_skip_special_keys(self):
        """Test that special keys are not merged"""
        merger = ConfigMerger()
        layer_defaults = {"reader": "json"}
        layer_config = {
            "source_path": "custom/path",
            "transformers_extend": ["type_cast"],
            "identity": ["id"],
        }

        result = merger.merge_with_defaults(layer_config, layer_defaults)

        # Special keys should not be in result
        assert "source_path" not in result
        assert "transformers_extend" not in result
        assert "identity" not in result

    def test_resolve_primary_keys_table_level(self):
        """Test that table-level identity has highest priority"""
        merger = ConfigMerger()
        table_def = {"identity": ["user_id", "session_id"]}
        layer_config = {"identity": ["id"]}
        layer_defaults = {"identity": ["default_id"]}

        keys = merger.resolve_primary_keys(table_def, layer_config, layer_defaults)

        assert keys == ["user_id", "session_id"]

    def test_resolve_primary_keys_layer_level(self):
        """Test that layer-level identity is used when no table-level"""
        merger = ConfigMerger()
        table_def = {}
        layer_config = {"identity": ["id"]}
        layer_defaults = {"identity": ["default_id"]}

        keys = merger.resolve_primary_keys(table_def, layer_config, layer_defaults)

        assert keys == ["id"]

    def test_resolve_primary_keys_defaults(self):
        """Test that default identity is used as fallback"""
        merger = ConfigMerger()
        table_def = {}
        layer_config = {}
        layer_defaults = {"identity": ["id"]}

        keys = merger.resolve_primary_keys(table_def, layer_config, layer_defaults)

        assert keys == ["id"]

    def test_resolve_primary_keys_none_found(self):
        """Test that empty list returned when no identity found"""
        merger = ConfigMerger()
        table_def = {}
        layer_config = {}
        layer_defaults = {}

        keys = merger.resolve_primary_keys(table_def, layer_config, layer_defaults)

        assert keys == []

    def test_merge_transformers_no_duplicates(self):
        """Test that merge removes duplicates"""
        merger = ConfigMerger()
        base = ["load_timestamp", "type_cast"]
        extend = ["load_timestamp", "redaction"]

        result = merger.merge_transformers(base, extend)

        assert result == ["load_timestamp", "type_cast", "redaction"]

    def test_merge_transformers_preserves_order(self):
        """Test that merge preserves order from base then extend"""
        merger = ConfigMerger()
        base = ["a", "b", "c"]
        extend = ["d", "e", "a"]  # 'a' is duplicate

        result = merger.merge_transformers(base, extend)

        assert result == ["a", "b", "c", "d", "e"]

    def test_merge_transformer_config(self):
        """Test merging transformer-specific config"""
        merger = ConfigMerger()
        global_config = {
            "privateai_url": "https://global.example.com",
            "privateai_batch_size": 500,
        }
        table_config = {"privateai_batch_size": 100}

        result = merger.merge_transformer_config(
            global_config,
            table_config,
            "batch_privateai_scrubber",
            "silver",
        )

        assert result["privateai_url"] == "https://global.example.com"
        assert result["privateai_batch_size"] == 100  # Override

    def test_resolve_sequence_by_list(self):
        """Test sequence_by as list is preserved"""
        merger = ConfigMerger()
        table_def = {"sequence_by": ["updated_at", "created_at"]}

        result = merger.resolve_sequence_by(table_def)

        assert result == ["updated_at", "created_at"]

    def test_resolve_sequence_by_string(self):
        """Test sequence_by as string is converted to list"""
        merger = ConfigMerger()
        table_def = {"sequence_by": "updated_at"}

        result = merger.resolve_sequence_by(table_def)

        assert result == ["updated_at"]

    def test_resolve_sequence_by_none(self):
        """Test missing sequence_by returns empty list"""
        merger = ConfigMerger()
        table_def = {}

        result = merger.resolve_sequence_by(table_def)

        assert result == []

    # ── Additional P0: all skip-keys verified ─────────────────────────────────

    def test_merge_with_defaults_primary_keys_skipped(self):
        """primary_keys from layer_config must not leak into the merged dict."""
        merger = ConfigMerger()
        result = merger.merge_with_defaults(
            layer_config={"primary_keys": ["id", "ts"], "reader": "json"},
            layer_defaults={},
        )
        assert "primary_keys" not in result
        assert result["reader"] == "json"

    def test_merge_with_defaults_sequence_by_skipped(self):
        """sequence_by from layer_config must not leak into the merged dict."""
        merger = ConfigMerger()
        result = merger.merge_with_defaults(
            layer_config={"sequence_by": ["updated_at"], "loader": "merge"},
            layer_defaults={},
        )
        assert "sequence_by" not in result
        assert result["loader"] == "merge"

    # ── P0: transformers direct-key replaces defaults ─────────────────────────

    def test_direct_transformers_key_replaces_defaults(self):
        """
        When layer_config specifies 'transformers' directly (not transformers_extend),
        merge_with_defaults replaces the default list entirely.
        This is the contract that prevents accidental merging.
        """
        merger = ConfigMerger()
        result = merger.merge_with_defaults(
            layer_config={"transformers": ["redaction"]},
            layer_defaults={"transformers": ["load_timestamp", "type_cast"]},
        )
        # The layer override wins outright
        assert result["transformers"] == ["redaction"]
        assert "load_timestamp" not in result["transformers"]
        assert "type_cast" not in result["transformers"]

    def test_transformers_extend_not_in_merged_result(self):
        """transformers_extend is a skip-key; it must never appear in merged dict."""
        merger = ConfigMerger()
        result = merger.merge_with_defaults(
            layer_config={"transformers_extend": ["redaction"]},
            layer_defaults={"transformers": ["load_timestamp"]},
        )
        assert "transformers_extend" not in result
        # Default transformers survive because the extend key was skipped
        assert result["transformers"] == ["load_timestamp"]

    # ── P1: merge_transformers edge cases ─────────────────────────────────────

    def test_merge_transformers_empty_base(self):
        """When base is empty, extend list is returned as-is."""
        merger = ConfigMerger()
        result = merger.merge_transformers([], ["load_timestamp", "redaction"])
        assert result == ["load_timestamp", "redaction"]

    def test_merge_transformers_empty_extend(self):
        """When extend is empty, base is returned unchanged."""
        merger = ConfigMerger()
        result = merger.merge_transformers(["load_timestamp"], [])
        assert result == ["load_timestamp"]

    def test_merge_transformers_both_empty(self):
        merger = ConfigMerger()
        assert merger.merge_transformers([], []) == []

    def test_merge_transformers_extend_all_duplicates_of_base(self):
        """Extending with only duplicates produces no new entries."""
        merger = ConfigMerger()
        base = ["load_timestamp", "type_cast", "redaction"]
        extend = ["load_timestamp", "type_cast", "redaction"]
        result = merger.merge_transformers(base, extend)
        assert result == base

    def test_merge_transformers_duplicates_within_extend_list(self):
        """Duplicates inside the extend list itself are collapsed."""
        merger = ConfigMerger()
        result = merger.merge_transformers(
            ["load_timestamp"], ["redaction", "redaction", "type_cast"]
        )
        assert result == ["load_timestamp", "redaction", "type_cast"]

    # ── P1: merge_with_defaults empty-input edge cases ────────────────────────

    def test_merge_with_defaults_empty_layer_config(self):
        """Empty layer_config returns layer_defaults verbatim."""
        merger = ConfigMerger()
        defaults = {
            "reader": "json",
            "loader": "merge",
            "transformers": ["load_timestamp"],
        }
        result = merger.merge_with_defaults({}, defaults)
        assert result == defaults

    def test_merge_with_defaults_empty_layer_defaults(self):
        """Empty layer_defaults returns only the non-skip keys from layer_config."""
        merger = ConfigMerger()
        result = merger.merge_with_defaults({"reader": "kafka", "loader": "append"}, {})
        assert result == {"reader": "kafka", "loader": "append"}

    # ── P1: merge_transformer_config edge case ────────────────────────────────

    def test_merge_transformer_config_empty_table_config_returns_global(self):
        """When table-level config is empty, global config is returned unchanged."""
        merger = ConfigMerger()
        global_config = {
            "privateai_url": "https://api.example.com",
            "privateai_batch_size": 500,
        }
        result = merger.merge_transformer_config(
            global_config, {}, "batch_privateai_scrubber", "silver"
        )
        assert result == global_config
