"""
Unit tests for ConfigLoader
"""

import sys
import tempfile
from pathlib import Path
from unittest.mock import Mock

# Add src directory to path for imports
sys.path.insert(0, str(Path(__file__).parent.parent.parent / "src"))

# Mock Databricks-specific imports before importing
sys.modules["pyspark.pipelines"] = Mock()
sys.modules["databricks.sdk.core"] = Mock()

from pipeline_framework.config.config_loader import ConfigLoader


class TestConfigLoader:
    """Test ConfigLoader class"""

    def test_load_yaml_basic(self):
        """Test loading basic YAML file"""
        # Create temporary YAML file
        with tempfile.NamedTemporaryFile(
            mode="w", suffix=".yml", delete=False
        ) as f:
            f.write("""
            table: test_table
            reader: json
            loader: merge
            """)
            temp_path = f.name

        try:
            loader = ConfigLoader()
            config = loader.load_yaml(temp_path)

            assert config["table"] == "test_table"
            assert config["reader"] == "json"
            assert config["loader"] == "merge"
        finally:
            Path(temp_path).unlink()

    def test_apply_environment_substitution_single_var(self):
        """Test substituting a single environment variable"""
        loader = ConfigLoader()
        content = "catalog: ctl_${env}_bronze"
        result = loader.apply_environment_substitution(content, {"env": "dev"})
        assert result == "catalog: ctl_dev_bronze"

    def test_apply_environment_substitution_multiple_vars(self):
        """Test substituting multiple environment variables"""
        loader = ConfigLoader()
        content = "path: s3://${bucket}/${env}/data"
        result = loader.apply_environment_substitution(
            content, {"bucket": "my-bucket", "env": "prod"}
        )
        assert result == "path: s3://my-bucket/prod/data"

    def test_apply_environment_substitution_multiple_occurrences(self):
        """Test substituting same variable multiple times"""
        loader = ConfigLoader()
        content = "catalog: ctl_${env}_bronze\nschema: ${env}_schema"
        result = loader.apply_environment_substitution(content, {"env": "stg"})
        assert "ctl_stg_bronze" in result
        assert "stg_schema" in result

    def test_apply_environment_substitution_no_vars(self):
        """Test content without variables remains unchanged"""
        loader = ConfigLoader()
        content = "table: test_table\nloader: merge"
        result = loader.apply_environment_substitution(content, {"env": "dev"})
        assert result == content

    def test_load_and_substitute(self):
        """Test combined load and substitution"""
        # Create temporary YAML file with variables
        with tempfile.NamedTemporaryFile(
            mode="w", suffix=".yml", delete=False
        ) as f:
            f.write("""
            table: test_table
            catalog: ctl_${env}_bronze
            source_prefix: s3://bucket/${env}/
            """)
            temp_path = f.name

        try:
            loader = ConfigLoader()
            config = loader.load_and_substitute(temp_path, {"env": "prod"})

            assert config["table"] == "test_table"
            assert config["catalog"] == "ctl_prod_bronze"
            assert config["source_prefix"] == "s3://bucket/prod/"
        finally:
            Path(temp_path).unlink()
