"""
Unit tests for ConfigMerger.
"""

import pytest
from hermes.pipeline_framework.config.config_merger import ConfigMerger


class TestConfigMerger:
    """Test suite for ConfigMerger class."""
    
    def test_merge_with_defaults_empty_layer_config(self):
        """Type: Edge - Verify empty layer_config returns defaults verbatim."""
        merger = ConfigMerger()
        layer_defaults = {
            "reader": "json",
            "loader": "merge",
            "transformers": ["load_timestamp"]
        }
        layer_config = {}
        
        result = merger.merge_with_defaults(layer_config, layer_defaults)
        
        assert result == {
            "reader": "json",
            "loader": "merge",
            "transformers": ["load_timestamp"]
        }
    
    def test_merge_with_defaults_empty_layer_defaults(self):
        """Type: Edge - Verify empty defaults returns layer_config."""
        merger = ConfigMerger()
        layer_defaults = {}
        layer_config = {"reader": "kafka", "loader": "append"}
        
        result = merger.merge_with_defaults(layer_config, layer_defaults)
        
        assert result == {"reader": "kafka", "loader": "append"}
    
    def test_merge_with_defaults_all_skip_keys_excluded(self):
        """Type: Unit/Regression - Verify skip keys not inherited from defaults."""
        merger = ConfigMerger()
        layer_config = {
            "source_path": "s3://bucket/foo",
            "transformers_extend": ["redaction"],
            "primary_keys": ["id"],
            "sequence_by": ["updated_at"],
            "identity": ["user_id"],
            "reader": "json",
        }
        layer_defaults = {"loader": "merge"}
        
        result = merger.merge_with_defaults(layer_config, layer_defaults)
        
        # Skip keys from layer_config ARE included
        assert result["source_path"] == "s3://bucket/foo"
        assert result["transformers_extend"] == ["redaction"]
        assert result["primary_keys"] == ["id"]
        assert result["sequence_by"] == ["updated_at"]
        assert result["identity"] == ["user_id"]
        
        # Non-skip keys are merged
        assert result["reader"] == "json"
        assert result["loader"] == "merge"
    
    def test_merge_with_defaults_skip_keys_not_in_layer_config_excluded_from_defaults(self):
        """Type: Regression - Verify skip keys in defaults but not layer_config are removed."""
        merger = ConfigMerger()
        layer_defaults = {
            "reader": "json",
            "source_path": "s3://default/path",  # skip key
            "identity": ["id"],  # skip key
        }
        layer_config = {
            "reader": "kafka",  # Override
        }
        
        result = merger.merge_with_defaults(layer_config, layer_defaults)
        
        assert "source_path" not in result
        assert "identity" not in result
        assert result["reader"] == "kafka"
    
    def test_resolve_primary_keys_all_three_levels_missing_returns_empty_list(self):
        """Type: Edge - Verify empty list when primary_keys missing everywhere."""
        merger = ConfigMerger()
        
        result = merger.resolve_primary_keys(
            table_def={},
            layer_config={},
            layer_defaults={}
        )
        
        assert result == []
    
    def test_resolve_primary_keys_table_def_takes_precedence(self):
        """Type: Unit - Verify table_def primary_keys takes precedence."""
        merger = ConfigMerger()
        
        result = merger.resolve_primary_keys(
            table_def={"primary_keys": ["table_id"]},
            layer_config={"primary_keys": ["layer_id"]},
            layer_defaults={"primary_keys": ["default_id"]}
        )
        
        assert result == ["table_id"]
    
    def test_resolve_primary_keys_layer_config_takes_precedence_over_defaults(self):
        """Type: Unit - Verify layer_config takes precedence over defaults."""
        merger = ConfigMerger()
        
        result = merger.resolve_primary_keys(
            table_def={},
            layer_config={"primary_keys": ["layer_id"]},
            layer_defaults={"primary_keys": ["default_id"]}
        )
        
        assert result == ["layer_id"]
    
    def test_merge_transformers_empty_base_list(self):
        """Type: Edge - Verify empty base list returns extend list."""
        merger = ConfigMerger()
        
        result = merger.merge_transformers([], ["redaction", "type_cast"])
        
        assert result == ["redaction", "type_cast"]
    
    def test_merge_transformers_empty_extend_list(self):
        """Type: Edge - Verify empty extend list returns base list."""
        merger = ConfigMerger()
        
        result = merger.merge_transformers(
            ["load_timestamp", "type_cast"],
            []
        )
        
        assert result == ["load_timestamp", "type_cast"]
    
    def test_merge_transformers_extend_list_all_duplicates_of_base(self):
        """Type: Edge - Verify duplicates are removed."""
        merger = ConfigMerger()
        base = ["load_timestamp", "type_cast", "redaction"]
        extend = ["load_timestamp", "type_cast", "redaction"]
        
        result = merger.merge_transformers(base, extend)
        
        assert result == ["load_timestamp", "type_cast", "redaction"]
        assert len(result) == 3
    
    def test_merge_transformers_extend_with_duplicates_within_extend_list(self):
        """Type: Edge - Verify duplicates within extend list are removed."""
        merger = ConfigMerger()
        base = ["load_timestamp"]
        extend = ["redaction", "redaction", "type_cast"]
        
        result = merger.merge_transformers(base, extend)
        
        assert result == ["load_timestamp", "redaction", "type_cast"]
    
    def test_merge_transformers_no_duplicates_preserves_order(self):
        """Type: Unit - Verify transformer order is preserved."""
        merger = ConfigMerger()
        
        result = merger.merge_transformers(
            ["load_timestamp", "type_cast"],
            ["redaction", "phone_trim"]
        )
        
        assert result == ["load_timestamp", "type_cast", "redaction", "phone_trim"]
    
    def test_merge_transformer_config_empty_table_config_returns_global(self):
        """Type: Edge - Verify empty table config returns global config."""
        merger = ConfigMerger()
        global_config = {
            "privateai_url": "https://api.example.com",
            "privateai_batch_size": 500
        }
        
        result = merger.merge_transformer_config(
            global_config,
            {},
            "batch_privateai_scrubber",
            "silver"
        )
        
        assert result == global_config
    
    def test_merge_transformer_config_table_overrides_global(self):
        """Type: Unit - Verify table config overrides global config."""
        merger = ConfigMerger()
        global_config = {"privateai_url": "https://api.global.com", "batch_size": 500}
        table_config = {"privateai_url": "https://api.table.com"}
        
        result = merger.merge_transformer_config(
            global_config,
            table_config,
            "batch_privateai_scrubber",
            "silver"
        )
        
        assert result["privateai_url"] == "https://api.table.com"
        assert result["batch_size"] == 500  # Preserved from global
