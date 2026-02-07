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

    def test_identity_maps_to_primary_keys(self):
        """Test that identity from table def maps to primary_keys in config"""
        yaml_content = """
layer_defaults:
  bronze:
    reader: json
    loader: merge

tables:
  - table: test_table
    identity: [id]
    bronze: {}
"""
        with tempfile.NamedTemporaryFile(mode="w", suffix=".yml", delete=False) as f:
            f.write(yaml_content)
            temp_path = f.name

        try:
            config = PipelineConfig.from_unified_yaml(
                yaml_path=temp_path, table_name="test_table", layer="bronze"
            )

            assert config.primary_keys == ["id"]
        finally:
            Path(temp_path).unlink()

    def test_identity_from_defaults(self):
        """Test that identity from defaults is preserved"""
        yaml_content = """
layer_defaults:
  bronze:
    reader: json
    loader: merge
    identity: [id]

tables:
  - table: test_table
    bronze: {}
"""
        with tempfile.NamedTemporaryFile(mode="w", suffix=".yml", delete=False) as f:
            f.write(yaml_content)
            temp_path = f.name

        try:
            config = PipelineConfig.from_unified_yaml(
                yaml_path=temp_path, table_name="test_table", layer="bronze"
            )

            # Identity from defaults should be in the config as primary_keys
            assert config.primary_keys == ["id"]
        finally:
            Path(temp_path).unlink()

    def test_table_identity_overrides_defaults(self):
        """Test that table-level identity overrides defaults"""
        yaml_content = """
layer_defaults:
  bronze:
    reader: json
    loader: merge
    identity: [id]

tables:
  - table: test_table
    identity: [user_id, session_id]
    bronze: {}
"""
        with tempfile.NamedTemporaryFile(mode="w", suffix=".yml", delete=False) as f:
            f.write(yaml_content)
            temp_path = f.name

        try:
            config = PipelineConfig.from_unified_yaml(
                yaml_path=temp_path, table_name="test_table", layer="bronze"
            )

            assert config.primary_keys == ["user_id", "session_id"]
        finally:
            Path(temp_path).unlink()

    def test_sequence_by_preserved(self):
        """Test that sequence_by is preserved from table def"""
        yaml_content = """
layer_defaults:
  bronze:
    reader: json
    loader: merge

tables:
  - table: test_table
    identity: [id]
    sequence_by: updated_at
    bronze: {}
"""
        with tempfile.NamedTemporaryFile(mode="w", suffix=".yml", delete=False) as f:
            f.write(yaml_content)
            temp_path = f.name

        try:
            config = PipelineConfig.from_unified_yaml(
                yaml_path=temp_path, table_name="test_table", layer="bronze"
            )

            assert config.sequence_by == ["updated_at"]
        finally:
            Path(temp_path).unlink()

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
                yaml_path=temp_path, table_name="test_table", layer="bronze"
            )

            # Should still have the original identity, not the override attempt
            assert config.primary_keys == ["id"]
        finally:
            Path(temp_path).unlink()

    def test_transformers_extend(self):
        """Test that transformers_extend adds to defaults"""
        yaml_content = """
layer_defaults:
  silver:
    reader: streaming_table
    loader: merge
    source_catalog: ctl_dev_bronze
    source_schema: chimeradb
    transformers:
      - load_timestamp

tables:
  - table: test_table
    identity: [id]
    silver:
      transformers_extend:
        - type_cast
"""
        with tempfile.NamedTemporaryFile(mode="w", suffix=".yml", delete=False) as f:
            f.write(yaml_content)
            temp_path = f.name

        try:
            config = PipelineConfig.from_unified_yaml(
                yaml_path=temp_path, table_name="test_table", layer="silver"
            )

            assert config.transformers == ["load_timestamp", "type_cast"]
        finally:
            Path(temp_path).unlink()

    def test_transformers_extend_no_duplicates(self):
        """Test that transformers_extend doesn't add duplicates"""
        yaml_content = """
layer_defaults:
  silver:
    reader: streaming_table
    loader: merge
    source_catalog: ctl_dev_bronze
    source_schema: chimeradb
    transformers:
      - load_timestamp

tables:
  - table: test_table
    identity: [id]
    silver:
      transformers_extend:
        - load_timestamp
        - type_cast
"""
        with tempfile.NamedTemporaryFile(mode="w", suffix=".yml", delete=False) as f:
            f.write(yaml_content)
            temp_path = f.name

        try:
            config = PipelineConfig.from_unified_yaml(
                yaml_path=temp_path, table_name="test_table", layer="silver"
            )

            assert config.transformers == ["load_timestamp", "type_cast"]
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
                yaml_path=temp_path, table_name="callers", layer="silver"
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
                yaml_path=temp_path, table_name="callers", layer="bronze"
            )
            bronze_counselors = PipelineConfig.from_unified_yaml(
                yaml_path=temp_path, table_name="counselors", layer="bronze"
            )
            silver_callers = PipelineConfig.from_unified_yaml(
                yaml_path=temp_path, table_name="callers", layer="silver"
            )
            silver_counselors = PipelineConfig.from_unified_yaml(
                yaml_path=temp_path, table_name="counselors", layer="silver"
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
  - table: raw_kafka
    bronze:
      loader: append
      reader: kafka
      identity: []  # Explicitly empty for append
      otherproperties:
        kafka:
          topic: test-topic
"""
        with tempfile.NamedTemporaryFile(mode="w", suffix=".yml", delete=False) as f:
            f.write(yaml_content)
            temp_path = f.name

        try:
            config = PipelineConfig.from_unified_yaml(
                yaml_path=temp_path, table_name="raw_kafka", layer="bronze"
            )

            # Should use the explicit empty identity from config, not defaults
            assert config.primary_keys == []
            assert config.loader == "append"
        finally:
            Path(temp_path).unlink()
