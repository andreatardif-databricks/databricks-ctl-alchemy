"""
Main entry point for streaming pipeline framework
Loads YAML config and creates table configurations for pipeline execution

This module has been simplified to use PipelineConfig.from_unified_yaml() which
eliminates intermediate dict building and makes PipelineConfig the central
config builder.
"""

import logging
import os
import sys

from pyspark.sql import SparkSession

# Setup module paths for imports
current_dir = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, current_dir)

from config.config_loader import ConfigLoader  # noqa: E402
from config.pipeline_config import PipelineConfig  # noqa: E402
from pipeline_coordinator import StreamingPipelineCoordinator  # noqa: E402

logger = logging.getLogger(__name__)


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

    # Load YAML to get table list
    loader = ConfigLoader()
    config = loader.load_and_substitute(config_path, {"env": env})
    tables = config.get("tables", [])

    logger.info("Found %d tables to process for %s layer", len(tables), layer)

    # Execute each table pipeline using PipelineConfig.from_unified_yaml()
    for idx, table_def in enumerate(tables):
        table_name = table_def["table"]
        logger.info(
            "\n=== Processing %s table %d/%d: %s ===",
            layer,
            idx + 1,
            len(tables),
            table_name,
        )

        # Build PipelineConfig directly from unified YAML
        pipeline_config = PipelineConfig.from_unified_yaml(
            yaml_path=config_path,
            table_name=table_name,
            layer=layer,
            env=env,
            user_prefix=user_prefix,
            spark=spark,
        )

        logger.info("Table config primary_keys: %s", pipeline_config.primary_keys)

        # Run pipeline with PipelineConfig object (coordinator now accepts it directly)
        coordinator = StreamingPipelineCoordinator(config=pipeline_config, spark=spark)
        coordinator.run()


# ============================================================================
# Deprecated functions - kept for backward compatibility
# ============================================================================


def load_yaml_config(config_path: str, env: str = "dev") -> dict:
    """
    DEPRECATED: Load YAML configuration file and substitute environment variables

    This function is kept for backward compatibility. New code should use
    PipelineConfig.from_unified_yaml() directly.

    Args:
        config_path: Path to YAML configuration file
        env: Environment name (dev, stg, prod) for variable substitution

    Returns:
        Parsed configuration dictionary with environment variables substituted
    """
    import warnings

    warnings.warn(
        "load_yaml_config() is deprecated. Use PipelineConfig.from_unified_yaml() instead.",
        DeprecationWarning,
        stacklevel=2,
    )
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
    DEPRECATED: Build layer-specific configuration from unified table definition

    This function is kept for backward compatibility. New code should use
    PipelineConfig.from_unified_yaml() directly.

    Args:
        table_def: Table definition from YAML
        layer_defaults: Layer defaults from YAML
        layer: 'bronze' or 'silver'
        user_prefix: Optional user prefix for table names (local deployments only)
        privateai_config: Optional global PrivateAI configuration

    Returns:
        Complete table configuration dictionary
    """
    import warnings

    warnings.warn(
        "build_table_config() is deprecated. Use PipelineConfig.from_unified_yaml() instead.",
        DeprecationWarning,
        stacklevel=2,
    )

    # Import helper modules for backward compatibility
    from config.config_merger import ConfigMerger
    from config.source_path_builder import SourcePathBuilder
    from config.table_name_resolver import TableNameResolver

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
    DEPRECATED: Create individual pipeline configurations for each table from unified YAML

    This function is kept for backward compatibility. New code should use
    PipelineConfig.from_unified_yaml() directly.

    Args:
        config: Loaded YAML configuration
        layer: 'bronze' or 'silver' - determines which config to build
        user_prefix: Optional user prefix for table names (local deployments only)
    """
    import warnings

    warnings.warn(
        "create_table_configs() is deprecated. Use PipelineConfig.from_unified_yaml() instead.",
        DeprecationWarning,
        stacklevel=2,
    )

    layer_defaults = config.get("layer_defaults", {}).get(layer, {})
    tables = config.get("tables", [])

    table_configs = []
    for table_def in tables:
        table_config = build_table_config(
            table_def, layer_defaults, layer, user_prefix, privateai_config
        )
        table_configs.append(table_config)

    return table_configs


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
