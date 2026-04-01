"""
Separate independent monitoring job for DLT pipelines.

This script runs as a standalone Databricks job that:
1. Discovers all active DLT pipelines in the workspace
2. Queries execution logs from system.event_logs
3. Aggregates metrics by pipeline
4. Pushes aggregated metrics to Datadog

Key design principle: This job is completely independent from pipeline code.
Pipeline failures cannot impact monitoring, and monitoring failures cannot impact pipelines.

For architectural details, see: docs/dlt-monitoring-to-datadog.md
"""

import argparse
import logging
import os
import sys
from datetime import datetime

from databricks.sdk import WorkspaceClient
from pyspark.sql import SparkSession

sys.path.append(os.path.abspath(".."))
from utils.monitoring.monitoring_client import MonitoringClient  # noqa: F401

logger = logging.getLogger(__name__)


def get_checkpoint_table(environment: str) -> str:
    """
    Get the full checkpoint table name for the given environment.

    Args:
        environment: Environment name (dev, stage, prod, external_contractors_v4c)

    Returns:
        Full table name (catalog.schema.table)
    """
    return f"ctl_{environment}_silver.commons.dlt_monitoring_checkpoint"


def load_last_timestamp(environment: str, spark: SparkSession = None) -> str | None:
    """
    Load the last processed timestamp from checkpoint Delta table.

    Args:
        environment: Environment name (dev, stage, prod, external_contractors_v4c)
        spark: SparkSession (auto-initialized if None)

    Returns:
        Last processed timestamp as ISO format string, or None if checkpoint doesn't exist
    """
    try:
        if spark is None:
            spark = SparkSession.builder.getOrCreate()

        checkpoint_table = get_checkpoint_table(environment)

        # Check if checkpoint table exists
        if not spark.catalog.tableExists(checkpoint_table):
            logger.info(
                "Checkpoint table does not exist yet. First run will query all logs."
            )
            return None

        # Query checkpoint table for this environment
        checkpoint_df = spark.sql(
            f"""
            SELECT last_timestamp
            FROM {checkpoint_table}
            WHERE environment = '{environment}'
            ORDER BY updated_at DESC
            LIMIT 1
            """  # noqa: S608
        )

        rows = checkpoint_df.collect()
        if rows:
            last_ts = rows[0]["last_timestamp"]
            if last_ts:
                logger.info(
                    f"Loaded last checkpoint timestamp for {environment}: {last_ts}"
                )
                return last_ts
        else:
            logger.info(
                f"No checkpoint found for {environment}. First run will query all logs."
            )
            return None
        return None
    except Exception as e:
        logger.warning(f"Failed to load checkpoint for {environment}: {e}")
        return None


def save_last_timestamp(
    environment: str, timestamp: str, spark: SparkSession = None
) -> None:
    """
    Save the last processed timestamp to checkpoint Delta table.

    Args:
        environment: Environment name (dev, stage, prod, external_contractors_v4c)
        timestamp: Timestamp to save (ISO format string)
        spark: SparkSession (auto-initialized if None)
    """
    try:
        if spark is None:
            spark = SparkSession.builder.getOrCreate()

        checkpoint_table = get_checkpoint_table(environment)
        updated_at = datetime.utcnow().isoformat()

        # Create or update checkpoint record in Delta table
        checkpoint_data = spark.createDataFrame(
            [
                {
                    "environment": environment,
                    "last_timestamp": timestamp,
                    "updated_at": updated_at,
                    "job_name": "dlt_pipeline_monitoring",
                }
            ]
        )

        # Append checkpoint record to table (creates table if it doesn't exist)
        checkpoint_data.write.format("delta").mode("append").option(
            "mergeSchema", "true"
        ).saveAsTable(checkpoint_table)

        logger.info(f"Saved checkpoint timestamp for {environment}: {timestamp}")
    except Exception as e:
        logger.warning(f"Failed to save checkpoint for {environment}: {e}")


def get_active_pipelines(workspace_client: WorkspaceClient = None) -> list[str]:
    """
    Discover all DLT pipelines in the workspace that use lakeflow connect.

    Uses Databricks Workspace API to list pipelines and filter for those using
    lakeflow connect. This ensures the monitoring job only tracks lakeflow connect
    pipelines.

    Args:
        workspace_client: WorkspaceClient instance. If None, will create one.

    Returns:
        List of pipeline IDs using lakeflow connect in the workspace.
    """
    if workspace_client is None:
        workspace_client = WorkspaceClient()

    try:
        pipelines = list(workspace_client.pipelines.list_pipelines())

        # Filter for pipelines that use lakeflow connect
        lakeflow_pipeline_ids = []
        # print(f"Pipelines in workspace: {pipelines}")
        for p in pipelines:
            try:
                # Get full pipeline details to check configuration
                pipeline_details = workspace_client.pipelines.get(
                    pipeline_id=p.pipeline_id
                )

                # Check if pipeline uses lakeflow connect by examining the spec
                if pipeline_details.spec:
                    spec_str = str(pipeline_details.spec).lower()
                    # Check for lakeflow/connect indicators in pipeline spec
                    if "salesforce-bronze-dlt-pipeline" in spec_str:
                        lakeflow_pipeline_ids.append(p.pipeline_id)
                        logger.debug(f"Pipeline {p.pipeline_id} uses lakeflow connect")
            except Exception as e:
                logger.debug(f"Could not check pipeline {p.pipeline_id} details: {e}")

        logger.info(
            f"Discovered {len(lakeflow_pipeline_ids)} lakeflow connect pipelines in workspace: "
            f"{lakeflow_pipeline_ids}"
        )
        return lakeflow_pipeline_ids
    except Exception as e:
        logger.error(f"Failed to discover pipelines: {e}", exc_info=True)
        raise


def query_dlt_event_logs(
    spark: SparkSession, pipeline_ids: list[str], from_timestamp: str | None = None
) -> list[dict]:
    """
    Query DLT event logs for specified pipelines.

    Fetches all event logs using event_log(<pipeline_id>) table function.
    If from_timestamp is provided, queries logs after that timestamp.
    Otherwise, queries all logs (uses checkpoint for incremental loads).

    Args:
        spark: SparkSession instance
        pipeline_ids: List of pipeline IDs to query
        from_timestamp: ISO format timestamp to query from (checkpoint-based)

    Returns:
        List of event log records as dictionaries (sorted by timestamp descending)
    """
    if not pipeline_ids:
        logger.warning("No pipeline IDs provided for event log query")
        return []

    try:
        logs = []
        max_timestamp = None

        for pipeline_id in pipeline_ids:
            logger.info(f"Querying event logs for pipeline: {pipeline_id}")

            # Determine time filter based on checkpoint
            if from_timestamp:
                time_filter = f"AND timestamp > '{from_timestamp}'"
                logger.debug(
                    f"Querying {pipeline_id} from checkpoint timestamp: {from_timestamp}"
                )
            else:
                # First run
                time_filter = ""
                logger.debug(
                    f"No checkpoint found, querying all logs for {pipeline_id}"
                )

            try:
                # event_log() is a DLT table-valued function scoped to specific pipeline
                # Safe: pipeline_id comes from trusted Databricks API (workspace_client.list_pipelines)
                query = f"""
                SELECT
                    event_type,
                    message,
                    timestamp,
                    details
                FROM
                    event_log('{pipeline_id}')
                WHERE
                    1=1
                    {time_filter}
                ORDER BY timestamp DESC
                """  # noqa: S608

                df = spark.sql(query)

                # Collect log rows for this pipeline
                for row in df.collect():
                    log_record = {
                        "pipeline_id": pipeline_id,
                        "event_type": row["event_type"],
                        "message": row["message"],
                        "timestamp": str(row["timestamp"]),
                        "details": str(row["details"]) if row["details"] else None,
                    }
                    logs.append(log_record)

                    # Track the latest (first) timestamp since results are ordered DESC
                    if max_timestamp is None:
                        max_timestamp = str(row["timestamp"])
            except Exception as e:
                logger.warning(
                    f"Failed to query event logs for pipeline {pipeline_id}: {e}. Continuing to next pipeline."
                )

        logger.info(
            f"Fetched {len(logs)} event logs across {len(pipeline_ids)} pipelines"
        )
        if max_timestamp:
            logger.debug(f"Latest log timestamp: {max_timestamp}")

        return logs
    except Exception as e:
        logger.error(f"Failed to query event logs: {e}", exc_info=True)
        raise


def push_to_datadog(
    monitoring_client: MonitoringClient, logs: list[dict], environment: str = "dev"
) -> None:
    """
    Push DLT event logs to Datadog.

    Sends all fetched event logs to Datadog with appropriate tags.

    Args:
        monitoring_client: MonitoringClient instance
        logs: List of event log records
        environment: Environment name (dev, stage, prod) for tagging
    """
    if not logs:
        logger.warning("No logs to push to Datadog")
        return

    try:
        # Transform logs into Datadog-compatible format
        entries = []
        for log in logs:
            entry = {
                "ddsource": "databricks",
                "service": "Alchemy",
                "env": environment,
                "pipeline_id": log["pipeline_id"],
                "event_type": log["event_type"],
                "message": log["message"],
                "timestamp": log["timestamp"],
                "details": [log["details"]] if log["details"] else [],
            }
            entries.append(entry)
        logger.info(f"Pushing {len(entries)} event logs to Datadog")
        monitoring_client.push_metrics(entries)
        logger.info(f"Successfully pushed {len(entries)} logs to Datadog")
    except Exception as e:
        logger.error(f"Failed to push logs to Datadog: {e}", exc_info=True)
        raise


def main(
    environment: str = "dev",
    workspace_client: WorkspaceClient = None,
    datadog_secret_arn: str | None = None,
    aws_region: str = "us-east-1",
    service_credential_name: str | None = None,
) -> None:
    """
    Main entry point for the independent monitoring job.

    Orchestrates the complete monitoring flow:
    1. Discover active pipelines
    2. Query event logs using checkpoint
    3. Push metrics to Datadog

    This job is completely independent and cannot impact pipeline execution.

    Args:
        environment: Environment name (dev, stage, prod, external_contractors_v4c)
        workspace_client: WorkspaceClient for testing (auto-created if None)
        datadog_secret_arn: AWS Secrets Manager ARN for Datadog credentials (optional)
        aws_region: AWS region for Secrets Manager (default: us-east-1)
        service_credential_name: Databricks service credential name for AWS (optional)
    """
    logger.info(f"Starting monitoring job for environment: {environment}")

    spark = None
    try:
        # Initialize Spark session
        spark = SparkSession.builder.getOrCreate()
        logger.info("Spark session initialized")

        # Step 1: Discover active pipelines
        active_pipelines = get_active_pipelines(workspace_client)

        if not active_pipelines:
            logger.warning("No active pipelines found in workspace. Exiting.")
            return

        logger.info(f"Discovered {len(active_pipelines)} active pipelines")

        # Step 2: Load checkpoint and query event logs
        last_timestamp = load_last_timestamp(environment, spark=spark)

        # Query logs from checkpoint timestamp (or all logs if no checkpoint)
        logs = query_dlt_event_logs(
            spark, active_pipelines, from_timestamp=last_timestamp
        )

        if not logs:
            logger.warning("No logs found in event logs. Pipelines may be inactive.")
            return

        logger.info(f"Fetched {len(logs)} event logs from pipelines")

        # Step 3: Initialize Datadog client
        logger.info("Initializing Datadog client from secret scope")
        logger.info(
            f"Datadog config - secret_arn: {datadog_secret_arn}, "
            f"aws_region: {aws_region}, service_credential: {service_credential_name}"
        )
        # Import dbutils for accessing Databricks secrets
        try:
            from pyspark.dbutils import DBUtils

            dbutils = DBUtils(spark)
        except Exception as e:
            logger.warning(f"Failed to initialize dbutils: {e}")
            dbutils = None

        # Use parameters passed from job configuration
        # Default to Databricks secret scope (datadog/api_key)
        # Note: "datadog" and "api-key" are secret scope/key names (configuration names),
        # not actual credentials. Real secrets are retrieved from Databricks at runtime.
        monitoring_client = MonitoringClient.from_secret_scope(
            secret_scope="datadog",  # noqa: S106
            secret_key="api-key",  # noqa: S106
            datadog_secret_arn=datadog_secret_arn,
            aws_region=aws_region,
            service_credential_name=service_credential_name,
            dbutils=dbutils,
        )

        # Step 4: Push logs to Datadog
        push_to_datadog(monitoring_client, logs, environment=environment)

        # Step 5: Save checkpoint (timestamp when logs were fetched)
        # Use current system time to mark when this job completed successfully
        current_timestamp = datetime.utcnow().isoformat()
        save_last_timestamp(environment, current_timestamp, spark=spark)

        logger.info("Monitoring job completed successfully")
    except Exception as e:
        logger.error(
            f"Monitoring job failed: {e}. (This does NOT impact pipeline execution)",
            exc_info=True,
        )
        # Re-raise to ensure job shows as failed in Databricks
        raise


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Separate monitoring job for DLT pipelines"
    )
    parser.add_argument(
        "--environment",
        default="dev",
        choices=["dev", "stage", "prod", "external_contractors_v4c"],
        help="Environment name (dev, stage, prod, external_contractors_v4c)",
    )
    parser.add_argument(
        "--datadog-secret-arn",
        dest="datadog_secret_arn",
        default=None,
        help="AWS Secrets Manager ARN for Datadog credentials (optional)",
    )
    parser.add_argument(
        "--aws-region",
        dest="aws_region",
        default="us-east-1",
        help="AWS region for Secrets Manager (default: us-east-1)",
    )
    parser.add_argument(
        "--service-credential-name",
        dest="service_credential_name",
        default=None,
        help="Databricks service credential name for AWS (optional)",
    )
    args = parser.parse_args()

    try:
        main(
            environment=args.environment,
            datadog_secret_arn=args.datadog_secret_arn,
            aws_region=args.aws_region,
            service_credential_name=args.service_credential_name,
        )
    except Exception as e:
        logger.error(f"Monitoring job failed with error: {e}", exc_info=True)
        raise
