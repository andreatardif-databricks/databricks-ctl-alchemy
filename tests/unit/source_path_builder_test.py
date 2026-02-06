"""
Unit tests for SourcePathBuilder
"""

import sys
from pathlib import Path
from unittest.mock import Mock

# Add src directory to path for imports
sys.path.insert(0, str(Path(__file__).parent.parent.parent / "src"))

# Mock Databricks-specific imports before importing
sys.modules["pyspark.pipelines"] = Mock()
sys.modules["databricks.sdk.core"] = Mock()

from pipeline_framework.config.source_path_builder import SourcePathBuilder


class TestSourcePathBuilder:
    """Test SourcePathBuilder class"""

    def test_build_bronze_source_path(self):
        """Test building bronze layer S3 path"""
        builder = SourcePathBuilder()
        layer_defaults = {
            "source_prefix": "s3://redpanda-ingest-raw/dryrundemo/public/"
        }

        path = builder.build_bronze_source_path("callers", layer_defaults)
        assert path == "s3://redpanda-ingest-raw/dryrundemo/public/callers"

    def test_build_bronze_source_path_no_prefix(self):
        """Test building bronze path without prefix"""
        builder = SourcePathBuilder()
        layer_defaults = {}

        path = builder.build_bronze_source_path("callers", layer_defaults)
        assert path == "callers"

    def test_build_silver_source_path(self):
        """Test building silver layer Delta table path"""
        builder = SourcePathBuilder()
        layer_defaults = {
            "source_catalog": "ctl_dev_bronze",
            "source_schema": "chimeradb",
        }

        path = builder.build_silver_source_path("callers", layer_defaults)
        assert path == "ctl_dev_bronze.chimeradb.callers"

    def test_build_silver_source_path_with_prefix(self):
        """Test building silver path with user-prefixed table name"""
        builder = SourcePathBuilder()
        layer_defaults = {
            "source_catalog": "ctl_dev_bronze",
            "source_schema": "chimeradb",
        }

        path = builder.build_silver_source_path(
            "john_callers", layer_defaults
        )
        assert path == "ctl_dev_bronze.chimeradb.john_callers"

    def test_build_source_path_bronze(self):
        """Test main build_source_path method for bronze"""
        builder = SourcePathBuilder()
        layer_config = {}
        layer_defaults = {"source_prefix": "s3://bucket/"}

        path = builder.build_source_path(
            layer="bronze",
            table_name="callers",
            layer_config=layer_config,
            layer_defaults=layer_defaults,
            original_table_name="callers",
        )
        assert path == "s3://bucket/callers"

    def test_build_source_path_silver(self):
        """Test main build_source_path method for silver"""
        builder = SourcePathBuilder()
        layer_config = {}
        layer_defaults = {
            "source_catalog": "ctl_dev_bronze",
            "source_schema": "chimeradb",
        }

        path = builder.build_source_path(
            layer="silver",
            table_name="john_callers",
            layer_config=layer_config,
            layer_defaults=layer_defaults,
            original_table_name="callers",
        )
        assert path == "ctl_dev_bronze.chimeradb.john_callers"

    def test_build_source_path_explicit_override(self):
        """Test that explicit source_path in config overrides auto-generation"""
        builder = SourcePathBuilder()
        layer_config = {"source_path": "custom://path/to/data"}
        layer_defaults = {"source_prefix": "s3://bucket/"}

        path = builder.build_source_path(
            layer="bronze",
            table_name="callers",
            layer_config=layer_config,
            layer_defaults=layer_defaults,
            original_table_name="callers",
        )
        assert path == "custom://path/to/data"

    def test_build_source_path_unknown_layer(self):
        """Test building path for unknown layer returns empty string"""
        builder = SourcePathBuilder()
        layer_config = {}
        layer_defaults = {}

        path = builder.build_source_path(
            layer="gold",
            table_name="callers",
            layer_config=layer_config,
            layer_defaults=layer_defaults,
            original_table_name="callers",
        )
        assert path == ""
