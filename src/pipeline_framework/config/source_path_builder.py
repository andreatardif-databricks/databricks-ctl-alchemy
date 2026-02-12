"""
Source path builder module.
Builds source paths for different layers and data sources.
"""

import logging

logger = logging.getLogger(__name__)


class SourcePathBuilder:
    """Builds source paths for different layers and readers"""

    def build_source_path(
        self,
        layer: str,
        table_name: str,
        layer_config: dict,
        layer_defaults: dict,
        original_table_name: str,
        src_table_name: str = None,
    ) -> str:
        """
        Build source path based on layer and configuration.

        Args:
            layer: Layer name ('bronze', 'silver', etc.)
            table_name: Table name (potentially with user prefix applied)
            layer_config: Layer-specific configuration from table definition
            layer_defaults: Default configuration for the layer
            original_table_name: Original table name without user prefix

        Returns:
            Source path string (S3 path, Delta table path, etc.)
        """
        # If source_path is explicitly provided, use it
        if "source_path" in layer_config:
            return layer_config["source_path"]

        src_name = src_table_name if src_table_name else original_table_name
        # Otherwise, auto-generate based on layer
        if layer == "bronze":
            return self.build_bronze_source_path(src_name, layer_defaults)
        if layer == "silver":
            return self.build_silver_source_path(src_name, layer_defaults)

        # For other layers, require explicit source_path
        logger.warning(
            "No source_path provided for layer '%s', table '%s'",
            layer,
            table_name,
        )
        return ""

    def build_bronze_source_path(self, table_name: str, layer_defaults: dict) -> str:
        """
        Build S3 source path for bronze layer.

        Bronze layer reads from S3 using ORIGINAL table name (not prefixed).
        S3 data files are organized by original table names.

        Args:
            table_name: Original table name (without user prefix)
            layer_defaults: Bronze layer defaults containing source_prefix

        Returns:
            S3 path string (e.g., "s3://bucket/path/table_name")
        """
        source_prefix = layer_defaults.get("source_prefix", "")
        path = f"{source_prefix}{table_name}"
        logger.debug("Built bronze source path: %s", path)
        return path

    def build_silver_source_path(self, table_name: str, layer_defaults: dict) -> str:
        """
        Build Delta table source path for silver layer.

        Silver layer reads from bronze catalog using prefixed table_name.
        Uses the same prefixed table_name as bronze to maintain consistency.

        Args:
            table_name: Table name (potentially with user prefix)
            layer_defaults: Silver layer defaults containing catalog and schema

        Returns:
            Delta table path (e.g., "catalog.schema.table_name")
        """
        source_catalog = layer_defaults.get("source_catalog", "")
        source_schema = layer_defaults.get("source_schema", "")
        path = f"{source_catalog}.{source_schema}.{table_name}"
        logger.debug("Built silver source path: %s", path)
        return path
