"""
SourcePathBuilder - Constructs source paths for bronze and silver layers.
"""

from typing import Dict, Any, Optional
import logging

logger = logging.getLogger(__name__)


class SourcePathBuilder:
    """Builds source paths based on layer and configuration."""
    
    def build_bronze_source_path(
        self, 
        original_table_name: str, 
        config: Dict[str, Any]
    ) -> str:
        """
        Build source path for bronze layer.
        
        Bronze paths use the original table name (not user-prefixed).
        Format: {source_prefix}/{original_table_name}
        
        Args:
            original_table_name: Original table name without user prefix
            config: Configuration dictionary
            
        Returns:
            Source path string
        """
        source_prefix = config.get("source_prefix", "")
        
        if not source_prefix:
            return original_table_name
        
        return f"{source_prefix}/{original_table_name}"
    
    def build_silver_source_path(
        self, 
        table_name: str,  # This is the prefixed name for silver
        config: Dict[str, Any]
    ) -> str:
        """
        Build source path for silver layer.
        
        Silver paths use the user-prefixed table name.
        Format: {source_catalog}.{source_schema}.{table_name}
        
        Args:
            table_name: Table name (with user prefix if applicable)
            config: Configuration dictionary
            
        Returns:
            Source path string
        """
        source_catalog = config.get("source_catalog", "")
        source_schema = config.get("source_schema", "")
        
        return f"{source_catalog}.{source_schema}.{table_name}"
    
    def build_source_path(
        self,
        layer: str,
        table_name: str,
        original_table_name: str,
        config: Dict[str, Any]
    ) -> str:
        """
        Build source path based on layer.
        
        Args:
            layer: Layer name ("bronze" or "silver")
            table_name: Table name (potentially with user prefix)
            original_table_name: Original table name without prefix
            config: Configuration dictionary
            
        Returns:
            Source path string, or empty string for unknown layer
        """
        # Explicit source_path overrides layer-specific logic
        if "source_path" in config:
            return config["source_path"]
        
        if layer == "bronze":
            return self.build_bronze_source_path(original_table_name, config)
        elif layer == "silver":
            return self.build_silver_source_path(table_name, config)
        else:
            logger.warning(f"Unknown layer '{layer}' in build_source_path")
            return ""
