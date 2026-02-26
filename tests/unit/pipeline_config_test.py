"""
Integration tests for PipelineConfig.from_unified_yaml().
"""

import pytest
import tempfile
from hermes.pipeline_framework.config.pipeline_config import PipelineConfig


class TestPipelineConfigUnifiedYAML:
    """Test suite for PipelineConfig.from_unified_yaml() integration."""
    
    def test_from_unified_yaml_both_layers_from_same_yaml_are_independent(self):
        """
        Type: Integration
        Verify bronze and silver configs from same YAML are independent.
        """
        yaml_content = """
layer_defaults:
  bronze:
    reader: json
    loader: append
    transformers: [load_timestamp]
  silver:
    reader: streaming_table
    loader: merge
    transformers: [load_timestamp, type_cast]

tables:
  - table: users
    identity: [id]
    bronze:
      source_path: s3://bucket/users
    silver:
      source_catalog: cat
      source_schema: sch
"""
        
        with tempfile.NamedTemporaryFile("w", suffix=".yml", delete=False) as f:
            f.write(yaml_content)
            path = f.name
        
        bronze_cfg = PipelineConfig.from_unified_yaml(path, "users", "bronze")
        silver_cfg = PipelineConfig.from_unified_yaml(path, "users", "silver")
        
        assert bronze_cfg.reader == "json"
        assert silver_cfg.reader == "streaming_table"
        assert bronze_cfg.source_path == "s3://bucket/users"
        assert silver_cfg.source_path == "cat.sch.users"
        assert bronze_cfg.transformers == ["load_timestamp"]
        assert silver_cfg.transformers == ["load_timestamp", "type_cast"]
        assert bronze_cfg.metadata["layer"] == "bronze"
        assert silver_cfg.metadata["layer"] == "silver"
        assert bronze_cfg is not silver_cfg
    
    def test_from_unified_yaml_table_without_bronze_key_returns_defaults(self):
        """Type: Edge - Verify missing layer key uses only defaults."""
        yaml_content = """
layer_defaults:
  bronze:
    reader: json
    loader: merge
    transformers: [load_timestamp]

tables:
  - table: users
    identity: [id]
"""
        
        with tempfile.NamedTemporaryFile("w", suffix=".yml", delete=False) as f:
            f.write(yaml_content)
            path = f.name
        
        config = PipelineConfig.from_unified_yaml(path, "users", "bronze")
        
        assert config.reader == "json"
        assert config.identity == ["id"]
    
    def test_from_unified_yaml_sequence_by_as_list_stays_list(self):
        """Type: Regression - Verify list sequence_by is preserved."""
        yaml_content = """
tables:
  - table: users
    identity: [id]
    silver:
      sequence_by: [updated_at, created_at]
"""
        
        with tempfile.NamedTemporaryFile("w", suffix=".yml", delete=False) as f:
            f.write(yaml_content)
            path = f.name
        
        config = PipelineConfig.from_unified_yaml(path, "users", "silver")
        
        assert config.sequence_by == ["updated_at", "created_at"]
    
    def test_from_unified_yaml_sequence_by_as_string_normalized_to_list(self):
        """Type: Regression - Verify string sequence_by is normalized to list."""
        yaml_content = """
tables:
  - table: users
    identity: [id]
    silver:
      sequence_by: updated_at
"""
        
        with tempfile.NamedTemporaryFile("w", suffix=".yml", delete=False) as f:
            f.write(yaml_content)
            path = f.name
        
        config = PipelineConfig.from_unified_yaml(path, "users", "silver")
        
        assert config.sequence_by == ["updated_at"]
    
    def test_from_unified_yaml_read_change_feed_true_propagated(self):
        """Type: Unit - Verify read_change_feed flag propagation."""
        yaml_content = """
tables:
  - table: users
    identity: [id]
    silver:
      read_change_feed: true
"""
        
        with tempfile.NamedTemporaryFile("w", suffix=".yml", delete=False) as f:
            f.write(yaml_content)
            path = f.name
        
        config = PipelineConfig.from_unified_yaml(path, "users", "silver")
        
        assert config.read_change_feed is True
    
    def test_from_unified_yaml_stored_as_scd_type_2_propagated(self):
        """Type: Unit - Verify SCD type 2 configuration."""
        yaml_content = """
tables:
  - table: users
    identity: [id]
    silver:
      stored_as_scd_type: 2
"""
        
        with tempfile.NamedTemporaryFile("w", suffix=".yml", delete=False) as f:
            f.write(yaml_content)
            path = f.name
        
        config = PipelineConfig.from_unified_yaml(path, "users", "silver")
        
        assert config.stored_as_scd_type == 2
    
    def test_from_unified_yaml_except_column_list_propagated(self):
        """Type: Unit - Verify except_column_list propagation."""
        yaml_content = """
tables:
  - table: users
    identity: [id]
    silver:
      except_column_list: [_change_type, _commit_version]
"""
        
        with tempfile.NamedTemporaryFile("w", suffix=".yml", delete=False) as f:
            f.write(yaml_content)
            path = f.name
        
        config = PipelineConfig.from_unified_yaml(path, "users", "silver")
        
        assert config.except_column_list == ["_change_type", "_commit_version"]
    
    def test_from_unified_yaml_apply_as_truncates_propagated(self):
        """Type: Unit - Verify apply_as_truncates propagation."""
        yaml_content = """
tables:
  - table: users
    identity: [id]
    silver:
      apply_as_truncates: "_change_type = 'truncate'"
"""
        
        with tempfile.NamedTemporaryFile("w", suffix=".yml", delete=False) as f:
            f.write(yaml_content)
            path = f.name
        
        config = PipelineConfig.from_unified_yaml(path, "users", "silver")
        
        assert config.apply_as_truncates == "_change_type = 'truncate'"
    
    def test_from_unified_yaml_table_properties_propagated(self):
        """Type: Unit - Verify table_properties propagation."""
        yaml_content = """
tables:
  - table: users
    identity: [id]
    silver:
      table_properties:
        delta.enableChangeDataFeed: "true"
"""
        
        with tempfile.NamedTemporaryFile("w", suffix=".yml", delete=False) as f:
            f.write(yaml_content)
            path = f.name
        
        config = PipelineConfig.from_unified_yaml(path, "users", "silver")
        
        assert config.table_properties == {"delta.enableChangeDataFeed": "true"}
    
    def test_from_unified_yaml_default_redaction_value_propagated(self):
        """Type: Unit - Verify default_redaction_value propagation."""
        yaml_content = """
tables:
  - table: users
    identity: [id]
    bronze:
      default_redaction_value: "[REDACTED]"
"""
        
        with tempfile.NamedTemporaryFile("w", suffix=".yml", delete=False) as f:
            f.write(yaml_content)
            path = f.name
        
        config = PipelineConfig.from_unified_yaml(path, "users", "bronze")
        
        assert config.default_redaction_value == "[REDACTED]"
    
    def test_from_unified_yaml_privateai_merge_not_applied_for_bronze(self):
        """
        Type: Regression (critical)
        Verify global privateai config NOT merged for bronze layer.
        """
        yaml_content = """
privateai:
  privateai_url: https://global.api.com
  batch_size: 1000

tables:
  - table: users
    identity: [id]
    bronze:
      transformers: [batch_privateai_scrubber]
      batch_privateai_scrubber:
        batch_size: 100
"""
        
        with tempfile.NamedTemporaryFile("w", suffix=".yml", delete=False) as f:
            f.write(yaml_content)
            path = f.name
        
        config = PipelineConfig.from_unified_yaml(path, "users", "bronze")
        
        # Global merge NOT applied for bronze
        assert config.batch_privateai_scrubber == {}
    
    def test_from_unified_yaml_privateai_merge_not_applied_when_scrubber_not_in_transformers(self):
        """
        Type: Regression
        Verify privateai merge skipped when scrubber not in transformers list.
        """
        yaml_content = """
privateai:
  privateai_url: https://global.api.com

tables:
  - table: users
    identity: [id]
    silver:
      transformers: [load_timestamp, type_cast]
"""
        
        with tempfile.NamedTemporaryFile("w", suffix=".yml", delete=False) as f:
            f.write(yaml_content)
            path = f.name
        
        config = PipelineConfig.from_unified_yaml(path, "users", "silver")
        
        assert config.batch_privateai_scrubber == {}
    
    def test_from_unified_yaml_catalog_and_schema_args_propagated(self):
        """Type: Unit - Verify catalog and schema arguments are used."""
        yaml_content = """
tables:
  - table: users
    identity: [id]
"""
        
        with tempfile.NamedTemporaryFile("w", suffix=".yml", delete=False) as f:
            f.write(yaml_content)
            path = f.name
        
        config = PipelineConfig.from_unified_yaml(
            path, "users", "bronze",
            catalog="ctl_prod",
            schema="ingest"
        )
        
        assert config.catalog == "ctl_prod"
        assert config.schema == "ingest"
    
    def test_from_unified_yaml_metadata_layer_always_set(self):
        """Type: Unit - Verify metadata.layer is always set."""
        yaml_content = """
tables:
  - table: users
    identity: [id]
"""
        
        with tempfile.NamedTemporaryFile("w", suffix=".yml", delete=False) as f:
            f.write(yaml_content)
            path = f.name
        
        bronze_cfg = PipelineConfig.from_unified_yaml(path, "users", "bronze")
        silver_cfg = PipelineConfig.from_unified_yaml(path, "users", "silver")
        
        assert bronze_cfg.metadata["layer"] == "bronze"
        assert silver_cfg.metadata["layer"] == "silver"
    
    def test_from_unified_yaml_transformers_extend_merged_with_base(self):
        """Type: Integration - Verify transformers_extend merges correctly."""
        yaml_content = """
layer_defaults:
  bronze:
    transformers: [load_timestamp, type_cast]

tables:
  - table: users
    identity: [id]
    bronze:
      transformers_extend: [redaction, phone_trim]
"""
        
        with tempfile.NamedTemporaryFile("w", suffix=".yml", delete=False) as f:
            f.write(yaml_content)
            path = f.name
        
        config = PipelineConfig.from_unified_yaml(path, "users", "bronze")
        
        assert config.transformers == [
            "load_timestamp", "type_cast", "redaction", "phone_trim"
        ]
    
    def test_from_unified_yaml_table_not_found_raises_value_error(self):
        """Type: Negative - Verify ValueError when table not found."""
        yaml_content = """
tables:
  - table: users
    identity: [id]
"""
        
        with tempfile.NamedTemporaryFile("w", suffix=".yml", delete=False) as f:
            f.write(yaml_content)
            path = f.name
        
        with pytest.raises(ValueError, match="not found"):
            PipelineConfig.from_unified_yaml(path, "nonexistent", "bronze")
    
    def test_from_unified_yaml_user_prefix_applied_to_table_name(self):
        """Type: Integration - Verify user_prefix is applied correctly."""
        yaml_content = """
tables:
  - table: callers
    identity: [id]
"""
        
        with tempfile.NamedTemporaryFile("w", suffix=".yml", delete=False) as f:
            f.write(yaml_content)
            path = f.name
        
        config = PipelineConfig.from_unified_yaml(
            path, "callers", "bronze",
            user_prefix="john@example.com"
        )
        
        assert config.table == "john_callers"
