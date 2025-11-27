"""
Unit tests for MergeLoader to validate target table name construction
"""
import pytest
from unittest.mock import Mock, patch, call
import sys
from pathlib import Path

# Add src to path
sys.path.insert(0, str(Path(__file__).parent.parent.parent / 'src' / 'pipeline_framework'))

from loader.loaders.merge_loader import MergeLoader
from config.pipeline_config import PipelineConfig


class TestMergeLoaderTargetTableConstruction:
    """Test cases for target table name construction in MergeLoader"""
    
    def test_target_with_catalog_and_schema(self):
        """Test that target table is fully qualified when catalog and schema are provided"""
        config = PipelineConfig(
            table="callers",
            catalog="dev_catalog",
            schema="silver",
            reader="json",
            loader="merge",
            primary_keys=["id"],
            sequence_by=["updated_at"]
        )
        
        loader = MergeLoader(config)
        
        with patch('loader.loaders.merge_loader.StreamingTableBuilder') as mock_builder:
            mock_reader = Mock()
            mock_transformer = Mock()
            
            loader.build_and_register(mock_reader, mock_transformer)
            
            # Verify register_cdc_flow was called with fully qualified table name
            call_args = mock_builder.register_cdc_flow.call_args
            assert call_args[1]['target'] == "dev_catalog.silver.callers"
            # Should not start with dots
            assert not call_args[1]['target'].startswith('.')
    
    def test_target_without_catalog_and_schema(self):
        """Test that target table is just table name when catalog and schema are empty"""
        config = PipelineConfig(
            table="callers",
            catalog="",
            schema="",
            reader="json",
            loader="merge",
            primary_keys=["id"],
            sequence_by=["updated_at"]
        )
        
        loader = MergeLoader(config)
        
        with patch('loader.loaders.merge_loader.StreamingTableBuilder') as mock_builder:
            mock_reader = Mock()
            mock_transformer = Mock()
            
            loader.build_and_register(mock_reader, mock_transformer)
            
            # Verify register_cdc_flow was called with just table name
            call_args = mock_builder.register_cdc_flow.call_args
            assert call_args[1]['target'] == "callers"
            # Should not have dots at the beginning
            assert not call_args[1]['target'].startswith('.')
    
    def test_target_with_only_catalog(self):
        """Test that target table is just table name when only catalog is provided"""
        config = PipelineConfig(
            table="callers",
            catalog="dev_catalog",
            schema="",
            reader="json",
            loader="merge",
            primary_keys=["id"],
            sequence_by=["updated_at"]
        )
        
        loader = MergeLoader(config)
        
        with patch('loader.loaders.merge_loader.StreamingTableBuilder') as mock_builder:
            mock_reader = Mock()
            mock_transformer = Mock()
            
            loader.build_and_register(mock_reader, mock_transformer)
            
            # Should fall back to just table name since both catalog AND schema must be present
            call_args = mock_builder.register_cdc_flow.call_args
            assert call_args[1]['target'] == "callers"
            assert not call_args[1]['target'].startswith('.')
    
    def test_target_with_only_schema(self):
        """Test that target table is just table name when only schema is provided"""
        config = PipelineConfig(
            table="callers",
            catalog="",
            schema="silver",
            reader="json",
            loader="merge",
            primary_keys=["id"],
            sequence_by=["updated_at"]
        )
        
        loader = MergeLoader(config)
        
        with patch('loader.loaders.merge_loader.StreamingTableBuilder') as mock_builder:
            mock_reader = Mock()
            mock_transformer = Mock()
            
            loader.build_and_register(mock_reader, mock_transformer)
            
            # Should fall back to just table name since both catalog AND schema must be present
            call_args = mock_builder.register_cdc_flow.call_args
            assert call_args[1]['target'] == "callers"
            assert not call_args[1]['target'].startswith('.')
    
    def test_no_double_dot_prefix(self):
        """Regression test: ensure target never starts with '..' (the bug we fixed)"""
        # This was the actual bug - empty strings for catalog/schema resulted in "..callers"
        config = PipelineConfig(
            table="callers",
            catalog="",
            schema="",
            reader="json",
            loader="merge",
            primary_keys=["id"]
        )
        
        loader = MergeLoader(config)
        
        with patch('loader.loaders.merge_loader.StreamingTableBuilder') as mock_builder:
            mock_reader = Mock()
            mock_transformer = Mock()
            
            loader.build_and_register(mock_reader, mock_transformer)
            
            call_args = mock_builder.register_cdc_flow.call_args
            target = call_args[1]['target']
            
            # The critical assertion - should never start with ..
            assert not target.startswith('..'), f"Target should not start with '..', got: {target}"
            assert target == "callers"


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
