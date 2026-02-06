"""
Main entry point for streaming pipeline framework
Loads YAML config and creates table configurations for pipeline execution

This module has been refactored to use modular components for better
maintainability and testability. The core orchestration logic remains
the same for backward compatibility.
"""

import logging
import os
import sys

from pyspark.sql import SparkSession

# Setup module paths for imports
current_dir = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, current_dir)

from config.config_loader import ConfigLoader  # noqa: E402
from config.config_merger import ConfigMerger  # noqa: E402
from config.source_path_builder import SourcePathBuilder  # noqa: E402
from config.table_name_resolver import TableNameResolver  # noqa: E402
from pipeline_coordinator import StreamingPipelineCoordinator  # noqa: E402

logger = logging.getLogger(__name__)


def load_yaml_config(config_path: str, env: str = "dev") -> dict:
    """
    Load YAML configuration file and substitute environment variables

    Args:
        config_path: Path to YAML configuration file
        env: Environment name (dev, stg, prod) for variable substitution

    Returns:
        Parsed configuration dictionary with environment variables substituted
    """
    loader = ConfigLoader()
    return loader.load_and_substitute(config_path, {"env": env})


def build_table_config(
    table_def: dict,
    layer_defaults: dict,
    layer: str,
    user_prefix: str = None,
    privateai_config: dict = None,
) -> dict:
    """
    Build layer-specific configuration from unified table definition

    Args:
        table_def: Table definition from YAML
        layer_defaults: Layer defaults from YAML
        layer: 'bronze' or 'silver'
        user_prefix: Optional user prefix for table names (local deployments only)
        privateai_config: Optional global PrivateAI configuration

    Returns:
        Complete table configuration dictionary
    """
    # Initialize helper modules
    name_resolver = TableNameResolver()
    path_builder = SourcePathBuilder()
    merger = ConfigMerger()

    layer_config = table_def.get(layer, {})

    # Start with layer defaults
    config = merger.merge_with_defaults(layer_config, layer_defaults)

    # Apply user prefix to table name for local deployments
    original_table_name = table_def["table"]
    table_name = name_resolver.apply_user_prefix(original_table_name, user_prefix)
    config["table"] = table_name

    # Build source path (auto-generate if not provided)
    source_path = path_builder.build_source_path(
        layer=layer,
        table_name=table_name,
        layer_config=layer_config,
        layer_defaults=layer_defaults,
        original_table_name=original_table_name,
    )
    config["source_path"] = source_path

    # Resolve primary keys with proper precedence
    primary_keys = merger.resolve_primary_keys(table_def, layer_config, layer_defaults)
    config["primary_keys"] = primary_keys

    # Resolve and normalize sequence_by
    sequence_by = merger.resolve_sequence_by(table_def)
    if sequence_by:
        config["sequence_by"] = sequence_by

    # Handle transformers_extend: merge with defaults
    if "transformers_extend" in layer_config:
        default_transformers = config.get("transformers", [])
        extended_transformers = layer_config["transformers_extend"]
        config["transformers"] = merger.merge_transformers(
            default_transformers, extended_transformers
        )

    # Handle PrivateAI configuration merging for silver layer
    if (
        layer == "silver"
        and privateai_config
        and "batch_privateai_scrubber" in config.get("transformers", [])
    ):
        table_scrubber_cfg = layer_config.get("batch_privateai_scrubber", {})
        config["batch_privateai_scrubber"] = merger.merge_transformer_config(
            privateai_config, table_scrubber_cfg, "batch_privateai_scrubber", layer
        )

    # Record layer in metadata
    metadata = config.get("metadata", {})
    metadata["layer"] = layer
    config["metadata"] = metadata

    return config


def create_table_configs(
    config: dict, layer: str, user_prefix: str = None, privateai_config: dict = None
) -> list:
    """
    Create individual pipeline configurations for each table from unified YAML

    Args:
        config: Loaded YAML configuration
        layer: 'bronze' or 'silver' - determines which config to build
        user_prefix: Optional user prefix for table names (local deployments only)
    """
    layer_defaults = config.get("layer_defaults", {}).get(layer, {})
    tables = config.get("tables", [])

    table_configs = []
    for table_def in tables:
        table_config = build_table_config(
            table_def, layer_defaults, layer, user_prefix, privateai_config
        )
        table_configs.append(table_config)

    return table_configs


def main(
    config_path: str,
    layer: str,
    env: str = "dev",
    user_prefix: str = None,
    spark: SparkSession = None,
):
    """
    Main entry point for pipeline execution

    Args:
        config_path: Path to unified tables.yml configuration file
        layer: 'bronze' or 'silver' - determines which layer to execute
        env: Environment name (dev, stg, prod) for variable substitution
        user_prefix: Optional user prefix for local deployments (email from workspace.current_user.userName).
                    When provided, firstname is extracted and prefixed to table and schema names.
        spark: SparkSession instance
    """
    logger.info("Loading config from %s", config_path)
    logger.info("Layer: %s", layer)
    logger.info("Environment: %s", env)
    logger.info("User prefix: %s", user_prefix)
    config = load_yaml_config(config_path, env)
    privateai_config = config.get("privateai", {})

    logger.info("Creating table configurations...")
    table_configs = create_table_configs(config, layer, user_prefix, privateai_config)
    logger.info("Found %d tables to process for %s layer", len(table_configs), layer)

    # Execute each table pipeline
    for idx, table_config in enumerate(table_configs):
        table_name = table_config.get("table", "unknown")
        logger.info(
            "\n=== Processing %s table %d/%d: %s ===",
            layer,
            idx + 1,
            len(table_configs),
            table_name,
        )
        logger.info("Table config primary_keys: %s", table_config.get("primary_keys"))
        coordinator = StreamingPipelineCoordinator(config=table_config, spark=spark)
        coordinator.run()


if __name__ == "__main__":
    # spark is provided as a global variable in Databricks/DLT notebooks
    # Try to use the existing spark session, or create one if it doesn't exist
    try:
        # Check if spark is already defined (DLT context)
        spark  # noqa: B018
    except NameError:
        # Not in DLT context, create SparkSession
        from pyspark.sql import SparkSession

        spark = SparkSession.builder.getOrCreate()

    # Get configuration from Spark conf (set by DAB in bronze_pipeline.yml and silver_pipeline.yml)
    config_path = spark.conf.get("config_path")
    layer = spark.conf.get("layer", "bronze")
    env = spark.conf.get("env", "dev")

    # For local deployments: user_prefix is set to workspace.current_user.userName (email format)
    # For non-local deployments: user_prefix defaults to null (from databricks.yml)
    user_prefix = spark.conf.get("user_prefix", None)
    if user_prefix and "@" in user_prefix:
        # Keep only the part before @ (e.g., "surya.test@v4c.ai" -> "surya.test")
        user_prefix = user_prefix.split("@")[0]

    if not config_path:
        raise RuntimeError(
            "Config path not provided. Set 'config_path' in Spark configuration"
        )

    logger.info("Using config path: %s", config_path)
    logger.info("Using layer: %s", layer)
    logger.info("Using environment: %s", env)
    logger.info(
        "Using user_prefix: %s (firstname will be prefixed to tables for local deployments)",
        user_prefix,
    )
    main(config_path, layer, env, user_prefix, spark)
