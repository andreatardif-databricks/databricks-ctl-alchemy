"""
Main entry point for the streaming pipeline framework.

Loads YAML config, iterates over tables, and for each table:
  1. Builds PipelineConfig
  2. Creates reader -> transformer chain -> loader
  3. Registers DLT streaming tables and flows
"""

import logging
import os
import sys

from pyspark.sql import SparkSession

# Setup module paths for imports
# In DLT context, __file__ may not be defined, so handle gracefully
try:
    current_dir = os.path.dirname(os.path.abspath(__file__))
    sys.path.insert(0, current_dir)
except NameError:
    pass

from loaders import create_loader  # noqa: E402
from pipeline_config import PipelineConfig, load_yaml_with_substitutions  # noqa: E402
from readers import create_reader  # noqa: E402
from transformers import create_transformer_pipeline  # noqa: E402

sys.path.append(os.path.abspath(".."))
from utils.datadog_event_hook import send_to_datadog  # noqa: F401, E402

logger = logging.getLogger(__name__)


def run_pipeline(config: PipelineConfig, spark: SparkSession = None):
    """Execute the complete pipeline flow for a single table."""
    reader = create_reader(config)
    transformer = create_transformer_pipeline(config.transformers, config)
    loader = create_loader(config)
    loader.build_and_register(reader, transformer)
    return loader


def main(
    config_path: str,
    layer: str,
    env: str = "dev",
    bundle_env: str = "dev",
    affiliate_suffix: str | None = None,
    user_prefix: str = None,
    spark: SparkSession = None,
):
    """
    Main entry point for pipeline execution.

    Args:
        config_path: Path to unified tables.yml configuration file
        layer: 'bronze' or 'silver'
        env: Environment name (dev, stg, prod)
        bundle_env: Bundle environment name
        affiliate_suffix: Affiliate-specific suffix for partitioned table names
        user_prefix: Optional user prefix for local deployments
        spark: SparkSession instance
    """
    logger.info("Loading config from %s", config_path)
    logger.info(
        "Layer: %s, Env: %s, Affiliate: %s, Prefix: %s",
        layer,
        env,
        affiliate_suffix,
        user_prefix,
    )

    workspace = spark.conf.get("workspace") if spark is not None else None
    service_credential_name = spark.conf.get("service_credential_name")
    datadog_secret_arn = spark.conf.get("datadog_secret_arn")
    aws_region = spark.conf.get("aws_region")

    # Load YAML once to get table list
    config = load_yaml_with_substitutions(
        config_path,
        {
            "env": env,
            "bundle_env": bundle_env,
            "affiliate_suffix": affiliate_suffix,
            "workspace": workspace,
            "service_credential_name": service_credential_name,
            "datadog_secret_arn": datadog_secret_arn,
            "aws_region": aws_region,
        },
    )
    tables = config.get("tables", [])

    logger.info("Found %d tables to process for %s layer", len(tables), layer)

    for idx, table_def in enumerate(tables):
        table_name = table_def["table"]
        logger.info(
            "\n=== Processing %s table %d/%d: %s ===",
            layer,
            idx + 1,
            len(tables),
            table_name,
        )

        pipeline_config = PipelineConfig.from_unified_yaml(
            yaml_path=config_path,
            table_name=table_name,
            layer=layer,
            env=env,
            bundle_env=bundle_env,
            affiliate_suffix=affiliate_suffix,
            workspace=workspace,
            user_prefix=user_prefix,
            spark=spark,
            service_credential_name=service_credential_name,
            datadog_secret_arn=datadog_secret_arn,
            aws_region=aws_region,
        )

        logger.info("Table config primary_keys: %s", pipeline_config.primary_keys)
        run_pipeline(pipeline_config, spark)


if __name__ == "__main__":
    try:
        spark  # noqa: B018
    except NameError:
        from pyspark.sql import SparkSession

        spark = SparkSession.builder.getOrCreate()

    config_path = spark.conf.get("config_path")
    layer = spark.conf.get("layer", "bronze")
    env = spark.conf.get("env", "dev")
    bundle_env = spark.conf.get("bundle_env", "dev")

    affiliate_suffix = spark.conf.get("affiliate_suffix", "ctl")

    user_prefix = spark.conf.get("user_prefix", None)
    if user_prefix and "@" in user_prefix:
        user_prefix = user_prefix.split("@")[0]

    if not config_path:
        raise RuntimeError(
            "Config path not provided. Set 'config_path' in Spark configuration"
        )

    logger.info("Using config path: %s", config_path)
    logger.info(
        "Using layer: %s, env: %s, affiliate: %s, prefix: %s",
        layer,
        env,
        affiliate_suffix,
        user_prefix,
    )
    main(config_path, layer, env, bundle_env, affiliate_suffix, user_prefix, spark)
