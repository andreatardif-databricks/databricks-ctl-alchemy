"""
Unit tests for ConfigLoader
"""

import sys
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
        result = loader.apply_environment_substitution(content, {"env": "stage"})
        assert "ctl_stage_bronze" in result
        assert "stage_schema" in result
