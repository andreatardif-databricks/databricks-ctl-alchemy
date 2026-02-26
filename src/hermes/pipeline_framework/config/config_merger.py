"""
ConfigMerger - Merges layer-specific configurations with defaults.
"""

from typing import Dict, List, Any, Optional


class ConfigMerger:
    """Merges table-level configuration with layer defaults."""
    
    # Keys that should NOT be inherited from defaults
    SKIP_KEYS = {"source_path", "transformers_extend", "primary_keys", "sequence_by", "identity"}
    
    def merge_with_defaults(
        self, 
        layer_config: Dict[str, Any], 
        layer_defaults: Dict[str, Any]
    ) -> Dict[str, Any]:
        """
        Merge layer_config with layer_defaults, excluding SKIP_KEYS.
        
        Args:
            layer_config: Table-specific configuration for this layer
            layer_defaults: Default configuration for the layer
            
        Returns:
            Merged configuration dictionary
        """
        result = layer_defaults.copy()
        
        # Apply layer_config, but skip certain keys
        for key, value in layer_config.items():
            if key not in self.SKIP_KEYS:
                result[key] = value
            else:
                # Skip keys are NOT merged from defaults but ARE included from layer_config
                result[key] = value
        
        # Remove skip keys if they only came from defaults
        for key in self.SKIP_KEYS:
            if key in result and key not in layer_config:
                del result[key]
        
        return result
    
    def resolve_primary_keys(
        self,
        table_def: Dict[str, Any],
        layer_config: Dict[str, Any],
        layer_defaults: Dict[str, Any]
    ) -> List[str]:
        """
        Resolve primary keys from table definition, layer config, or layer defaults.
        
        Priority order: table_def > layer_config > layer_defaults
        
        Returns:
            List of primary key column names, or empty list if none found
        """
        if "primary_keys" in table_def:
            return table_def["primary_keys"]
        if "primary_keys" in layer_config:
            return layer_config["primary_keys"]
        if "primary_keys" in layer_defaults:
            return layer_defaults["primary_keys"]
        return []
    
    def merge_transformers(
        self, 
        base_transformers: List[str], 
        extend_transformers: List[str]
    ) -> List[str]:
        """
        Merge base transformers with extend transformers, removing duplicates.
        
        Args:
            base_transformers: Base list of transformer names
            extend_transformers: Additional transformers to append
            
        Returns:
            Combined list with duplicates removed, preserving order
        """
        combined = list(base_transformers)
        
        for transformer in extend_transformers:
            if transformer not in combined:
                combined.append(transformer)
        
        return combined
    
    def merge_transformer_config(
        self,
        global_config: Dict[str, Any],
        table_config: Dict[str, Any],
        transformer_name: str,
        layer: str
    ) -> Dict[str, Any]:
        """
        Merge global and table-level transformer configuration.
        
        Args:
            global_config: Global transformer configuration
            table_config: Table-specific transformer configuration
            transformer_name: Name of the transformer
            layer: Layer name ("bronze" or "silver")
            
        Returns:
            Merged configuration for the transformer
        """
        if not table_config:
            return global_config.copy()
        
        # For now, table config takes full precedence
        # TODO: Implement deep merge logic for nested configs
        result = global_config.copy()
        result.update(table_config)
        return result
