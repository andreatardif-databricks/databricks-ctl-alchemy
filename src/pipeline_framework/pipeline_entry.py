"""
Main entry point for streaming pipeline framework
Loads YAML config and creates table configurations for pipeline execution
"""

import inspect
import logging
import os
import sys

from pyspark.sql import SparkSession

try:
    current_dir = os.path.dirname(os.path.abspath(__file__))
except NameError:
    # Fallback: use inspect to find the current file
    current_dir = os.path.dirname(
        os.path.abspath(inspect.getfile(inspect.currentframe()))
    )

sys.path.insert(0, current_dir)

import yaml
from pipeline_coordinator import StreamingPipelineCoordinator

sys.path.append(os.path.abspath(".."))
from utils.datadog_event_hook import send_to_datadog  # noqa: F401

logger = logging.getLogger(__name__)


def load_yaml_config(config_path: str, env: str = "dev") -> dict:
    """
    Load YAML configuration file and substitute environment variables

    Args:
        config_path: Path to YAML configuration file
        env: Environment name (dev, stg, prod) for variable substitution
    """
    with open(config_path) as f:
        content = f.read()

    # Substitute environment variables
    content = content.replace("${env}", env)

    return yaml.safe_load(content)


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
    """
    layer_config = table_def.get(layer, {})

    # Start with layer defaults
    config = dict(layer_defaults)

    # For local deployments: prefix table names with user's firstname
    # user_prefix is passed from DAB as workspace.current_user.userName (e.g., "surya@v4c.ai")
    table_name = table_def["table"]
    if user_prefix:
        # Extract firstname from email (part before @ and any dots/underscores)
        # Example: "surya.test@v4c.ai" -> "surya"
        firstname = user_prefix.split(".")[0].split("_")[0]
        table_name = f"{firstname}_{table_name}"
    config["table"] = table_name

    # Auto-generate source_path if not provided in layer-specific config
    if "source_path" not in layer_config:
        if layer == "bronze":
            # Bronze: read from S3 using ORIGINAL table name (not prefixed)
            # S3 data files are organized by original table names.
            source_prefix = layer_defaults.get("source_prefix", "")
            config["source_path"] = f"{source_prefix}{table_def['table']}"
        else:  # silver
            # Silver: read from bronze catalog using prefixed table_name
            # Use the same prefixed table_name as bronze to maintain consistency
            source_catalog = layer_defaults["source_catalog"]
            source_schema = layer_defaults["source_schema"]
            config["source_path"] = f"{source_catalog}.{source_schema}.{table_name}"
    else:
        config["source_path"] = layer_config["source_path"]

    # Add identity/primary_keys (used by both layers for merge/CDC)
    # Priority: table-level identity > layer-specific identity > defaults identity
    if "identity" in table_def:
        config["primary_keys"] = table_def["identity"]
    elif "identity" in layer_config:
        # Layer-specific identity (including empty list for append loaders)
        config["primary_keys"] = layer_config["identity"]
    elif "identity" in layer_defaults:
        config["primary_keys"] = layer_defaults["identity"]

    # Add CDC sequence_by (used by both layers for merge/CDC)
    if "sequence_by" in table_def:
        seq_val = table_def["sequence_by"]
        config["sequence_by"] = seq_val if isinstance(seq_val, list) else [seq_val]

    # Merge layer-specific overrides (vrd_filters, transformers, etc.)
    for key, value in layer_config.items():
        if key not in [
            "source_path",
            "transformers_extend",
            "primary_keys",
            "sequence_by",
            "identity",  # Already handled above
        ]:  # Don't override auto-generated or table-level values
            config[key] = value

    # Handle transformers_extend: add to existing transformers from defaults
    if "transformers_extend" in layer_config:
        default_transformers = config.get("transformers", [])
        extended_transformers = layer_config["transformers_extend"]
        # Combine defaults + extended, removing duplicates while preserving order
        combined = list(default_transformers)
        for transformer in extended_transformers:
            if transformer not in combined:
                combined.append(transformer)
        config["transformers"] = combined

    if (
        layer == "silver"
        and privateai_config
        and "batch_privateai_scrubber" in config.get("transformers", [])
    ):
        table_scrubber_cfg = layer_config.get("batch_privateai_scrubber", {})

        merged_scrubber_cfg = dict(privateai_config)
        merged_scrubber_cfg.update(table_scrubber_cfg)

        config["batch_privateai_scrubber"] = merged_scrubber_cfg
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

    # Register generic quarantine table for silver layer
    if layer == "silver" and table_configs:
        # Get catalog from first table config to determine quarantine table location
        # first_table_config = table_configs[0]
        # catalog = first_table_config.get("catalog")
        # if catalog:
        from loader.streaming_table_builder import StreamingTableBuilder

        quarantine_table = (
            "ctl_external_contractors_v4c_silver.system.quarantine_records"
        )
        logger.info("Registering generic quarantine table: %s", quarantine_table)
        StreamingTableBuilder.register_generic_quarantine_table(
            "ctl_external_contractors_v4c_silver", "system"
        )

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
        logger.info("Table config identity: %s", table_config.get("identity"))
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
