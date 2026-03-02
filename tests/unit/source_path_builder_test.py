"""
Unit tests for SourcePathBuilder.
"""

import pytest
from hermes.pipeline_framework.config.source_path_builder import SourcePathBuilder


class TestSourcePathBuilder:
    """Test suite for SourcePathBuilder class."""
    
    def test_build_bronze_source_path_empty_source_prefix(self):
        """Type: Edge - Verify empty source_prefix returns table name only."""
        builder = SourcePathBuilder()
        
        result = builder.build_bronze_source_path("callers", {"source_prefix": ""})
        
        assert result == "callers"
    
    def test_build_bronze_source_path_missing_source_prefix_key(self):
        """Type: Edge - Verify missing source_prefix returns table name only."""
        builder = SourcePathBuilder()
        
        result = builder.build_bronze_source_path("callers", {})
        
        assert result == "callers"
    
    def test_build_bronze_source_path_with_prefix(self):
        """Type: Unit - Verify source_prefix is prepended correctly."""
        builder = SourcePathBuilder()
        
        result = builder.build_bronze_source_path(
            "callers",
            {"source_prefix": "s3://bucket/raw"}
        )
        
        assert result == "s3://bucket/raw/callers"
    
    def test_build_silver_source_path_missing_catalog_and_schema(self):
        """Type: Edge - Verify empty catalog and schema produce dot-prefixed path."""
        builder = SourcePathBuilder()
        
        result = builder.build_silver_source_path("callers", {})
        
        assert result == "..callers"
    
    def test_build_silver_source_path_with_catalog_and_schema(self):
        """Type: Unit - Verify full 3-part name construction."""
        builder = SourcePathBuilder()
        
        result = builder.build_silver_source_path(
            "callers",
            {"source_catalog": "ctl", "source_schema": "ingest"}
        )
        
        assert result == "ctl.ingest.callers"
    
    def test_build_source_path_explicit_source_path_overrides_bronze(self):
        """Type: Regression - Verify explicit source_path overrides bronze logic."""
        builder = SourcePathBuilder()
        
        result = builder.build_source_path(
            layer="bronze",
            table_name="callers",
            original_table_name="callers",
            config={"source_path": "s3://override/path", "source_prefix": "s3://ignored"}
        )
        
        assert result == "s3://override/path"
    
    def test_build_source_path_explicit_source_path_overrides_silver(self):
        """Type: Regression - Verify explicit source_path overrides silver logic."""
        builder = SourcePathBuilder()
        
        result = builder.build_source_path(
            layer="silver",
            table_name="callers",
            original_table_name="callers",
            config={
                "source_path": "catalog.schema.override_table",
                "source_catalog": "ignored",
                "source_schema": "ignored"
            }
        )
        
        assert result == "catalog.schema.override_table"
    
    def test_build_source_path_unknown_layer_returns_empty_string(self):
        """Type: Negative/Edge - Verify unknown layer returns empty string."""
        builder = SourcePathBuilder()
        
        result = builder.build_source_path(
            layer="gold",
            table_name="callers",
            original_table_name="callers",
            config={}
        )
        
        assert result == ""
    
    def test_build_source_path_user_prefix_applied_to_silver_not_bronze(self):
        """
        Type: Regression (critical behavioral contract)
        Verify bronze uses original_table_name, silver uses prefixed table_name.
        """
        builder = SourcePathBuilder()
        
        bronze_path = builder.build_source_path(
            layer="bronze",
            table_name="john_callers",  # prefixed name
            original_table_name="callers",  # original name
            config={"source_prefix": "s3://bucket"}
        )
        
        silver_path = builder.build_source_path(
            layer="silver",
            table_name="john_callers",  # prefixed name
            original_table_name="callers",  # original name
            config={"source_catalog": "cat", "source_schema": "sch"}
        )
        
        assert bronze_path == "s3://bucket/callers"  # Uses original_table_name
        assert silver_path == "cat.sch.john_callers"  # Uses prefixed table_name
