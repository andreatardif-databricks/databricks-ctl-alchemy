"""
Configuration merger module.
Handles merging configurations with proper precedence rules.
"""

import logging
from typing import Any

logger = logging.getLogger(__name__)


class ConfigMerger:
    """Handles merging of configuration with proper precedence rules"""

    def merge_with_defaults(
        self, layer_config: dict, layer_defaults: dict
    ) -> dict[str, Any]:
        """
        Merge layer-specific configuration with defaults.

        Args:
            layer_config: Layer-specific overrides from table definition
            layer_defaults: Default configuration for the layer

        Returns:
            Merged configuration dictionary
        """
        # Start with a copy of defaults
        merged = dict(layer_defaults)

        # Merge layer-specific overrides
        # Skip keys that are handled specially
        skip_keys = {
            "source_path",  # Handled by SourcePathBuilder
            "transformers_extend",  # Handled by merge_transformers
            "primary_keys",  # Handled by resolve_primary_keys
            "sequence_by",  # Handled separately
            "identity",  # Converted to primary_keys
        }

        for key, value in layer_config.items():
            if key not in skip_keys:
                merged[key] = value

        return merged

    def resolve_primary_keys(
        self, table_def: dict, layer_config: dict, layer_defaults: dict
    ) -> list[str]:
        """
        Resolve primary keys with proper precedence.

        Priority order (highest to lowest):
        1. table_def["identity"] - table-level identity
        2. layer_config["identity"] - layer-specific identity
        3. layer_defaults["identity"] - default identity

        Args:
            table_def: Complete table definition
            layer_config: Layer-specific configuration
            layer_defaults: Default configuration for layer

        Returns:
            List of primary key column names
        """
        # Check table-level identity first (highest priority)
        if "identity" in table_def:
            keys = table_def["identity"]
            logger.debug(
                "Using table-level identity as primary_keys: %s", keys
            )
            return keys

        # Check layer-specific identity
        if "identity" in layer_config:
            keys = layer_config["identity"]
            logger.debug(
                "Using layer-specific identity as primary_keys: %s", keys
            )
            return keys

        # Fall back to defaults
        if "identity" in layer_defaults:
            keys = layer_defaults["identity"]
            logger.debug("Using default identity as primary_keys: %s", keys)
            return keys

        # No identity found
        logger.debug("No identity/primary_keys found in configuration")
        return []

    def merge_transformers(
        self, base_transformers: list[str], extend_transformers: list[str]
    ) -> list[str]:
        """
        Merge transformer lists, removing duplicates while preserving order.

        Args:
            base_transformers: Base list of transformers (from defaults)
            extend_transformers: Transformers to add (from transformers_extend)

        Returns:
            Combined list with duplicates removed, order preserved

        Example:
            >>> merger = ConfigMerger()
            >>> merger.merge_transformers(
            ...     ["load_timestamp", "type_cast"],
            ...     ["load_timestamp", "redaction"]
            ... )
            ["load_timestamp", "type_cast", "redaction"]
        """
        # Start with base transformers
        combined = list(base_transformers)

        # Add extended transformers that aren't already present
        for transformer in extend_transformers:
            if transformer not in combined:
                combined.append(transformer)

        logger.debug("Merged transformers: %s", combined)
        return combined

    def merge_transformer_config(
        self,
        global_config: dict,
        table_config: dict,
        transformer_name: str,
        layer: str,
    ) -> dict[str, Any]:
        """
        Merge global and table-specific configuration for a transformer.

        This handles special cases like PrivateAI configuration where
        global settings can be overridden per table.

        Args:
            global_config: Global transformer configuration
            table_config: Table-specific transformer configuration
            transformer_name: Name of the transformer (e.g., "batch_privateai_scrubber")
            layer: Current layer (e.g., "silver")

        Returns:
            Merged configuration for the transformer
        """
        # Start with global config
        merged = dict(global_config)

        # Merge table-specific overrides
        merged.update(table_config)

        logger.debug(
            "Merged %s config for layer %s: %s",
            transformer_name,
            layer,
            merged,
        )
        return merged

    def resolve_sequence_by(self, table_def: dict) -> list[str]:
        """
        Resolve and normalize sequence_by field.

        Converts single string to list for consistency.

        Args:
            table_def: Table definition

        Returns:
            List of sequence_by column names (empty if not specified)
        """
        if "sequence_by" not in table_def:
            return []

        seq_val = table_def["sequence_by"]
        if isinstance(seq_val, list):
            return seq_val
        return [seq_val]
