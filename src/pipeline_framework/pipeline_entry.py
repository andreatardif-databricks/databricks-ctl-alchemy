"""
Main entry point for streaming pipeline framework
Loads YAML config and creates table configurations for pipeline execution
"""

import inspect
import os
import sys

from pyspark.sql import SparkSession

# Add current directory to path for absolute imports to work
# Try multiple methods since __file__ might not be available in some environments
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


def build_table_config(table_def: dict, defaults: dict, layer: str) -> dict:
    """
    Build layer-specific configuration from unified table definition

    Args:
        table_def: Table definition from YAML
        defaults: Layer defaults from YAML
        layer: 'bronze' or 'silver'
    """
    layer_config = table_def.get(layer, {})

    # Start with defaults
    config = dict(defaults)

    # Add table name
    config["table"] = table_def["table"]

    # Auto-generate source_path if not provided in layer-specific config
    if "source_path" not in layer_config:
        if layer == "bronze":
            # Bronze: read from S3
            source_prefix = defaults.get("source_prefix", "")
            config["source_path"] = f"{source_prefix}{table_def['table']}"
        else:  # silver
            # Silver: read from bronze catalog
            source_catalog = defaults["source_catalog"]
            source_schema = defaults["source_schema"]
            config["source_path"] = (
                f"{source_catalog}.{source_schema}.{table_def['table']}"
            )
    else:
        config["source_path"] = layer_config["source_path"]

    # Add identity (used by both layers)
    if "identity" in table_def:
        if layer == "bronze":
            config["identity"] = table_def["identity"]
        else:  # silver needs it as primary_keys for CDC
            config["primary_keys"] = table_def["identity"]

    # Add CDC sequence_by for silver layer
    if layer == "silver" and "sequence_by" in table_def:
        config["sequence_by"] = [table_def["sequence_by"]]

    # Merge layer-specific overrides (vrd_filters, transformers, etc.)
    for key, value in layer_config.items():
        if key not in ["source_path"]:  # Don't override auto-generated values
            config[key] = value

    return config


def create_table_configs(config: dict, layer: str) -> list:
    """
    Create individual pipeline configurations for each table from unified YAML

    Args:
        config: Loaded YAML configuration
        layer: 'bronze' or 'silver' - determines which config to build
    """
    defaults = config.get("defaults", {}).get(layer, {})
    tables = config.get("tables", [])

    table_configs = []
    for table_def in tables:
        table_config = build_table_config(table_def, defaults, layer)
        table_configs.append(table_config)

    return table_configs


def main(config_path: str, layer: str, env: str = "dev", spark: SparkSession = None):
    """
    Main entry point for pipeline execution

    Args:
        config_path: Path to unified tables.yml configuration file
        layer: 'bronze' or 'silver' - determines which layer to execute
        env: Environment name (dev, stg, prod) for variable substitution
        spark: SparkSession instance
    """
    print(f"Loading config from {config_path}")
    print(f"Layer: {layer}")
    print(f"Environment: {env}")
    config = load_yaml_config(config_path, env)

    print("Creating table configurations...")
    table_configs = create_table_configs(config, layer)
    print(f"Found {len(table_configs)} tables to process for {layer} layer")

    # Execute each table pipeline
    for idx, table_config in enumerate(table_configs):
        table_name = table_config.get("table", "unknown")
        print(
            f"\n=== Processing {layer} table {idx + 1}/{len(table_configs)}: {table_name} ==="
        )
        coordinator = StreamingPipelineCoordinator(config=table_config, spark=spark)
        coordinator.run()


if __name__ == "__main__":
    # spark is provided as a global variable in Databricks notebooks
    try:
        spark
    except NameError:
        from pyspark.sql import SparkSession

        spark = SparkSession.builder.getOrCreate()

    # Get config path, layer, and environment from Spark config (set by DAB)
    config_path = spark.conf.get("config_path")
    layer = spark.conf.get("layer", "bronze")  # Default to bronze if not specified
    env = spark.conf.get("env", "dev")  # Default to dev if not specified

    if not config_path:
        raise RuntimeError(
            "Config path not provided. Set 'config_path' in Spark configuration"
        )

    print(f"Using config path: {config_path}")
    print(f"Using layer: {layer}")
    print(f"Using environment: {env}")
    main(config_path, layer, env, spark)
