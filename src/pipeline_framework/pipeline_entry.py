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
# In DLT context, __file__ may not be defined, so handle gracefully
try:
    current_dir = os.path.dirname(os.path.abspath(__file__))
    sys.path.insert(0, current_dir)
except NameError:
    # __file__ not defined in DLT/notebook context
    # Imports will work via installed wheel package
    pass

from config.config_loader import ConfigLoader  # noqa: E402
from config.pipeline_config import PipelineConfig  # noqa: E402
from pipeline_coordinator import StreamingPipelineCoordinator  # noqa: E402

sys.path.append(os.path.abspath(".."))
from utils.datadog_event_hook import send_to_datadog  # noqa: F401

logger = logging.getLogger(__name__)


def main(
    config_path: str,
    layer: str,
    env: str = "dev",
    bundle_env: str = "dev",
    affiliate_suffix: str | None = None,
    user_prefix: str = None,
    spark: SparkSession = None,
    redpanda_account_env: str = "preprod",
):
    """
    Main entry point for pipeline execution

    Args:
        config_path: Path to unified tables.yml configuration file
        layer: 'bronze' or 'silver' - determines which layer to execute
        env: Environment name (dev, stg, prod) for variable substitution
        affiliate_suffix: Affiliate-specific suffix for partitioned table names
                         (e.g. 'ctl' for prod/stage, 'dedryrun' for dev).
                         Set via DLT pipeline configuration 'affiliate_suffix'.
                         If None, ${affiliate_suffix} placeholders will not be substituted.
        user_prefix: Optional user prefix for local deployments (email from workspace.current_user.userName).
                    When provided, firstname is extracted and prefixed to table and schema names.
        spark: SparkSession instance
    """
    logger.info("Loading config from %s", config_path)
    logger.info("Layer: %s", layer)
    logger.info("Environment: %s", env)
    logger.info("Affiliate suffix: %s", affiliate_suffix)
    logger.info("User prefix: %s", user_prefix)

    # Load YAML to get table list
    workspace = spark.conf.get("workspace") if spark is not None else None
    service_credential_name = spark.conf.get("service_credential_name")
    datadog_secret_arn = spark.conf.get("datadog_secret_arn")
    encryption_key_secret_arn = spark.conf.get("encryption_key_secret_arn")
    aws_region = spark.conf.get("aws_region")
    redpanda_account_env = spark.conf.get("redpanda_account_env", "preprod")
    global_config_path = (
        spark.conf.get("global_config_path", "") if spark is not None else ""
    )
    privateai_url = spark.conf.get("privateai_url", "") if spark is not None else ""
    privateai_batch_size = (
        spark.conf.get("privateai_batch_size", "100") if spark is not None else "100"
    )

    substitutions = {
        "env": env,
        "bundle_env": bundle_env,
        "affiliate_suffix": affiliate_suffix,
        "workspace": workspace,
        "service_credential_name": service_credential_name,
        "datadog_secret_arn": datadog_secret_arn,
        "encryption_key_secret_arn": encryption_key_secret_arn,
        "aws_region": aws_region,
        "redpanda_account_env": redpanda_account_env,
        "privateai_url": privateai_url,
        "privateai_batch_size": privateai_batch_size,
    }

    loader = ConfigLoader()
    config = loader.load_merged(global_config_path, config_path, substitutions)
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
            global_config_path=global_config_path,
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
            encryption_key_secret_arn=encryption_key_secret_arn,
            aws_region=aws_region,
            redpanda_account_env=redpanda_account_env,
            privateai_url=privateai_url,
            privateai_batch_size=privateai_batch_size,
        )

        logger.info("Table config primary_keys: %s", pipeline_config.primary_keys)

        # Run pipeline with PipelineConfig object (coordinator now accepts it directly)
        coordinator = StreamingPipelineCoordinator(config=pipeline_config, spark=spark)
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
    bundle_env = spark.conf.get("bundle_env", "dev")

    # affiliate_suffix is set per environment in databricks.yml / environments/*.yml
    # e.g. 'ctl' for stage/prod, 'dedryrun' for dev
    affiliate_suffix = spark.conf.get("affiliate_suffix", "ctl")

    # For local deployments: user_prefix is set to workspace.current_user.userName (email format)
    # For non-local deployments: user_prefix defaults to null (from databricks.yml)
    user_prefix = spark.conf.get("user_prefix", None)
    if user_prefix and "@" in user_prefix:
        # Keep only the part before @ (e.g., "surya.test@v4c.ai" -> "surya.test")
        user_prefix = user_prefix.split("@")[0]

    redpanda_account_env = spark.conf.get("redpanda_account_env", "preprod")

    if not config_path:
        raise RuntimeError(
            "Config path not provided. Set 'config_path' in Spark configuration"
        )

    logger.info("Using config path: %s", config_path)
    logger.info("Using layer: %s", layer)
    logger.info("Using environment: %s", env)
    logger.info("Using affiliate_suffix: %s", affiliate_suffix)
    logger.info(
        "Using user_prefix: %s (firstname will be prefixed to tables for local deployments)",
        user_prefix,
    )
    main(
        config_path,
        layer,
        env,
        bundle_env,
        affiliate_suffix,
        user_prefix,
        spark,
        redpanda_account_env,
    )
