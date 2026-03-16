"""
Unit tests for PipelineConfig.from_unified_yaml()
"""

import sys
import tempfile
from pathlib import Path
from unittest.mock import Mock

import pytest

# Add src directory to path for imports
sys.path.insert(0, str(Path(__file__).parent.parent.parent / "src"))

# Mock Databricks-specific imports before importing
sys.modules["pyspark.pipelines"] = Mock()
sys.modules["databricks.sdk.core"] = Mock()

from pipeline_framework.config.pipeline_config import PipelineConfig


class TestPipelineConfigFromUnifiedYaml:
    """Test PipelineConfig.from_unified_yaml() method"""

    def test_from_unified_yaml_bronze_basic(self):
        """Test building bronze config from unified YAML"""
        # Create temporary unified YAML file
        yaml_content = """
layer_defaults:
  bronze:
    reader: json
    loader: merge
    source_prefix: s3://bucket/path/
    identity: [id]
    transformers:
      - load_timestamp

tables:
  - table: test_table
    sequence_by: updated_at
    bronze: {}
"""
        with tempfile.NamedTemporaryFile(mode="w", suffix=".yml", delete=False) as f:
            f.write(yaml_content)
            temp_path = f.name

        try:
            config = PipelineConfig.from_unified_yaml(
                yaml_path=temp_path,
                table_name="test_table",
                layer="bronze",
                env="dev",
                affiliate_suffix="test",
            )

            assert config.table == "test_table"
            assert config.reader == "json"
            assert config.loader == "merge"
            assert config.source_path == "s3://bucket/path/test_table"
            assert config.primary_keys == ["id"]
            assert config.sequence_by == ["updated_at"]
            assert config.transformers == ["load_timestamp"]
            assert config.metadata["layer"] == "bronze"
        finally:
            Path(temp_path).unlink()

    def test_from_unified_yaml_silver_basic(self):
        """Test building silver config from unified YAML"""
        yaml_content = """
layer_defaults:
  silver:
    reader: streaming_table
    loader: merge
    source_catalog: ctl_dev_bronze
    source_schema: testdb
    identity: [id]
    transformers:
      - load_timestamp

tables:
  - table: test_table
    sequence_by: updated_at
    silver: {}
"""
        with tempfile.NamedTemporaryFile(mode="w", suffix=".yml", delete=False) as f:
            f.write(yaml_content)
            temp_path = f.name

        try:
            config = PipelineConfig.from_unified_yaml(
                yaml_path=temp_path,
                table_name="test_table",
                layer="silver",
                env="dev",
                affiliate_suffix="test",
            )

            assert config.table == "test_table"
            assert config.reader == "streaming_table"
            assert config.source_path == "ctl_dev_bronze.testdb.test_table"
            assert config.primary_keys == ["id"]
        finally:
            Path(temp_path).unlink()

    def test_from_unified_yaml_with_env_substitution(self):
        """Test environment variable substitution"""
        yaml_content = """
layer_defaults:
  bronze:
    reader: json
    loader: merge
    source_prefix: s3://bucket/${env}/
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
                yaml_path=temp_path,
                table_name="test_table",
                layer="bronze",
                env="prod",
                affiliate_suffix="test",
            )

            assert config.source_path == "s3://bucket/prod/test_table"
        finally:
            Path(temp_path).unlink()

    def test_from_unified_yaml_with_user_prefix(self):
        """Test user prefix application for local development"""
        yaml_content = """
layer_defaults:
  bronze:
    reader: json
    loader: merge
    source_prefix: s3://bucket/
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
                yaml_path=temp_path,
                table_name="test_table",
                layer="bronze",
                env="dev",
                affiliate_suffix="test",
                user_prefix="john_",
            )

            assert config.table == "john_test_table"
            # Verify user prefix was correctly applied (john.doe@example.com -> john_)
            assert config.table.startswith("john_")
            # Source path should use original name for S3
            assert config.source_path == "s3://bucket/test_table"
        finally:
            Path(temp_path).unlink()

    def test_from_unified_yaml_table_level_identity_override(self):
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
                yaml_path=temp_path,
                table_name="test_table",
                layer="bronze",
                affiliate_suffix="test",
            )

            assert config.primary_keys == ["user_id", "session_id"]
        finally:
            Path(temp_path).unlink()

    def test_from_unified_yaml_transformers_extend(self):
        """Test transformers_extend adds to defaults"""
        yaml_content = """
layer_defaults:
  silver:
    reader: streaming_table
    loader: merge
    source_catalog: ctl_dev_bronze
    source_schema: testdb
    identity: [id]
    transformers:
      - load_timestamp

tables:
  - table: test_table
    silver:
      transformers_extend:
        - type_cast
        - redaction
"""
        with tempfile.NamedTemporaryFile(mode="w", suffix=".yml", delete=False) as f:
            f.write(yaml_content)
            temp_path = f.name

        try:
            config = PipelineConfig.from_unified_yaml(
                yaml_path=temp_path,
                table_name="test_table",
                layer="silver",
                affiliate_suffix="test",
            )

            assert config.transformers == [
                "load_timestamp",
                "type_cast",
                "redaction",
            ]
        finally:
            Path(temp_path).unlink()

    def test_from_unified_yaml_privateai_config_merge(self):
        """Test global PrivateAI config merging"""
        yaml_content = """
privateai:
  privateai_url: "https://global.example.com"
  privateai_batch_size: 500

layer_defaults:
  silver:
    reader: streaming_table
    loader: merge
    source_catalog: ctl_dev_bronze
    source_schema: testdb
    identity: [id]
    transformers:
      - batch_privateai_scrubber

tables:
  - table: test_table
    silver:
      batch_privateai_scrubber:
        privateai_batch_size: 100
"""
        with tempfile.NamedTemporaryFile(mode="w", suffix=".yml", delete=False) as f:
            f.write(yaml_content)
            temp_path = f.name

        try:
            config = PipelineConfig.from_unified_yaml(
                yaml_path=temp_path,
                table_name="test_table",
                layer="silver",
                affiliate_suffix="test",
            )

            # Should have merged config
            assert (
                config.batch_privateai_scrubber["privateai_url"]
                == "https://global.example.com"
            )
            # Table-specific override
            assert config.batch_privateai_scrubber["privateai_batch_size"] == 100
        finally:
            Path(temp_path).unlink()

    def test_from_unified_yaml_table_not_found(self):
        """Test error when table not found"""
        yaml_content = """
layer_defaults:
  bronze:
    reader: json
    loader: merge

tables:
  - table: table_a
    bronze: {}
  - table: table_b
    bronze: {}
"""
        with tempfile.NamedTemporaryFile(mode="w", suffix=".yml", delete=False) as f:
            f.write(yaml_content)
            temp_path = f.name

        try:
            with pytest.raises(ValueError, match="Table 'nonexistent' not found"):
                PipelineConfig.from_unified_yaml(
                    yaml_path=temp_path,
                    table_name="nonexistent",
                    layer="bronze",
                    affiliate_suffix="test",
                )
        finally:
            Path(temp_path).unlink()

    def test_from_unified_yaml_layer_specific_override(self):
        """Test layer-specific config overrides"""
        yaml_content = """
layer_defaults:
  bronze:
    reader: json
    loader: merge
    source_prefix: s3://default/

tables:
  - table: test_table
    bronze:
      source_path: s3://custom/path/data
      loader: append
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

            assert config.source_path == "s3://custom/path/data"
            assert config.loader == "append"
        finally:
            Path(temp_path).unlink()

    def test_from_unified_yaml_multiple_tables(self):
        """Test building configs for multiple tables from same YAML"""
        yaml_content = """
layer_defaults:
  bronze:
    reader: json
    loader: merge
    source_prefix: s3://bucket/
    identity: [id]

tables:
  - table: callers
    sequence_by: updated_at
    bronze: {}
  - table: counselors
    sequence_by: created_at
    bronze: {}
"""
        with tempfile.NamedTemporaryFile(mode="w", suffix=".yml", delete=False) as f:
            f.write(yaml_content)
            temp_path = f.name

        try:
            # Build config for first table
            config1 = PipelineConfig.from_unified_yaml(
                yaml_path=temp_path,
                table_name="callers",
                layer="bronze",
                affiliate_suffix="test",
            )

            # Build config for second table
            config2 = PipelineConfig.from_unified_yaml(
                yaml_path=temp_path,
                table_name="counselors",
                layer="bronze",
                affiliate_suffix="test",
            )

            assert config1.table == "callers"
            assert config1.sequence_by == ["updated_at"]

            assert config2.table == "counselors"
            assert config2.sequence_by == ["created_at"]
        finally:
            Path(temp_path).unlink()

    def test_from_unified_yaml_duplicate_table_names(self):
        """Test duplicate table names fail fast."""
        yaml_content = """
layer_defaults:
  bronze:
    reader: json
    loader: merge

tables:
  - table: test_table
    bronze: {}
  - table: test_table
    bronze: {}
"""
        with tempfile.NamedTemporaryFile(mode="w", suffix=".yml", delete=False) as f:
            f.write(yaml_content)
            temp_path = f.name

        try:
            with pytest.raises(ValueError, match="Duplicate table names detected"):
                PipelineConfig.from_unified_yaml(
                    yaml_path=temp_path,
                    table_name="test_table",
                    layer="bronze",
                    affiliate_suffix="test",
                )
        finally:
            Path(temp_path).unlink()

    def test_pipeline_config_requires_reader_and_loader(self):
        """Test __post_init__ requires reader and loader."""
        with pytest.raises(ValueError, match="must specify a reader"):
            PipelineConfig(
                table="test_table",
                reader="",
                loader="merge",
                strict_validation=True,
            )

        with pytest.raises(ValueError, match="must specify a loader"):
            PipelineConfig(
                table="test_table",
                reader="json",
                loader="",
                strict_validation=True,
            )

    def test_pipeline_config_accepts_legacy_reader_and_type_cast_aliases(self):
        """Test backward compatibility for legacy constructor arguments."""
        config = PipelineConfig(
            table="test_table",
            reader_type="json",
            type_cast={"id": "long"},
        )

        assert config.reader == "json"
        assert config.type_cast_config == {"id": "long"}

    def test_pipeline_config_prefers_canonical_fields_over_legacy_aliases(self):
        """Test canonical fields take precedence when both canonical and legacy are set."""
        config = PipelineConfig(
            table="test_table",
            reader="streaming_table",
            reader_type="json",
            type_cast={"id": "long"},
            type_cast_config={"id": "int"},
        )

        assert config.reader == "streaming_table"
        assert config.type_cast_config == {"id": "int"}
