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

    # ── P0: user-prefix isolation contract ───────────────────────────────────
    # Bronze MUST use original_table_name (no prefix); S3 data is organised by
    # original names.  Silver MUST use the prefixed table_name so the Bronze
    # catalog source matches the registered table.

    def test_bronze_uses_original_name_not_prefixed(self):
        """
        Bronze path is built from original_table_name even when a user prefix
        has been applied to table_name.  S3 files are keyed on original names.
        """
        builder = SourcePathBuilder()
        path = builder.build_source_path(
            layer="bronze",
            table_name="john_callers",  # prefixed
            layer_config={},
            layer_defaults={"source_prefix": "s3://raw-bucket/"},
            original_table_name="callers",  # original
        )
        assert path == "s3://raw-bucket/callers"
        assert "john" not in path

    def test_silver_uses_prefixed_table_name(self):
        """
        Silver path is built from the (potentially prefixed) table_name so that
        it matches the bronze Delta table registered under the prefixed name.
        """
        builder = SourcePathBuilder()
        path = builder.build_source_path(
            layer="silver",
            table_name="john_callers",  # prefixed
            layer_config={},
            layer_defaults={
                "source_catalog": "ctl_dev_bronze",
                "source_schema": "chimeradb",
            },
            original_table_name="callers",
        )
        assert path == "ctl_dev_bronze.chimeradb.john_callers"
        assert "john_callers" in path

    def test_explicit_source_path_overrides_even_with_prefix(self):
        """Explicit source_path in layer_config takes precedence in all layers."""
        builder = SourcePathBuilder()
        path = builder.build_source_path(
            layer="bronze",
            table_name="john_callers",
            layer_config={"source_path": "s3://override/path"},
            layer_defaults={"source_prefix": "s3://raw-bucket/"},
            original_table_name="callers",
        )
        assert path == "s3://override/path"

    # ── P1: edge cases for build_bronze_source_path ───────────────────────────

    def test_build_bronze_source_path_empty_source_prefix(self):
        """An empty source_prefix string results in just the table name."""
        builder = SourcePathBuilder()
        result = builder.build_bronze_source_path("callers", {"source_prefix": ""})
        assert result == "callers"

    def test_build_bronze_source_path_missing_source_prefix_key(self):
        """Missing source_prefix key also results in just the table name."""
        builder = SourcePathBuilder()
        result = builder.build_bronze_source_path("callers", {})
        assert result == "callers"

    def test_build_silver_source_path_missing_catalog_and_schema(self):
        """Missing catalog and schema keys produce '..table_name' (docs the behaviour)."""
        builder = SourcePathBuilder()
        result = builder.build_silver_source_path("callers", {})
        assert result == "..callers"
