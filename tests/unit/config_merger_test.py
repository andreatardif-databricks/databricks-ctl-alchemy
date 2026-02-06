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

    def test_merge_with_defaults_empty_config(self):
        """Test merging with empty config uses all defaults"""
        merger = ConfigMerger()
        layer_defaults = {"reader": "json", "loader": "merge"}
        layer_config = {}

        result = merger.merge_with_defaults(layer_config, layer_defaults)

        assert result == layer_defaults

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

        keys = merger.resolve_primary_keys(
            table_def, layer_config, layer_defaults
        )

        assert keys == ["user_id", "session_id"]

    def test_resolve_primary_keys_layer_level(self):
        """Test that layer-level identity is used when no table-level"""
        merger = ConfigMerger()
        table_def = {}
        layer_config = {"identity": ["id"]}
        layer_defaults = {"identity": ["default_id"]}

        keys = merger.resolve_primary_keys(
            table_def, layer_config, layer_defaults
        )

        assert keys == ["id"]

    def test_resolve_primary_keys_defaults(self):
        """Test that default identity is used as fallback"""
        merger = ConfigMerger()
        table_def = {}
        layer_config = {}
        layer_defaults = {"identity": ["id"]}

        keys = merger.resolve_primary_keys(
            table_def, layer_config, layer_defaults
        )

        assert keys == ["id"]

    def test_resolve_primary_keys_none_found(self):
        """Test that empty list returned when no identity found"""
        merger = ConfigMerger()
        table_def = {}
        layer_config = {}
        layer_defaults = {}

        keys = merger.resolve_primary_keys(
            table_def, layer_config, layer_defaults
        )

        assert keys == []

    def test_merge_transformers_no_duplicates(self):
        """Test that merge removes duplicates"""
        merger = ConfigMerger()
        base = ["load_timestamp", "type_cast"]
        extend = ["load_timestamp", "redaction"]

        result = merger.merge_transformers(base, extend)

        assert result == ["load_timestamp", "type_cast", "redaction"]

    def test_merge_transformers_empty_extend(self):
        """Test merging with empty extend list"""
        merger = ConfigMerger()
        base = ["load_timestamp"]
        extend = []

        result = merger.merge_transformers(base, extend)

        assert result == ["load_timestamp"]

    def test_merge_transformers_empty_base(self):
        """Test merging with empty base list"""
        merger = ConfigMerger()
        base = []
        extend = ["load_timestamp", "redaction"]

        result = merger.merge_transformers(base, extend)

        assert result == ["load_timestamp", "redaction"]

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
