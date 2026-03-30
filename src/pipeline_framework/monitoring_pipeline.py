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
import json
import logging
import sys
from datetime import datetime

from databricks.sdk import WorkspaceClient
from pyspark.sql import SparkSession

try:
    from utils.monitoring.monitoring_client import MonitoringClient
except ImportError:
    # Fallback for local testing
    MonitoringClient = None

logger = logging.getLogger(__name__)

# Checkpoint file to track last processed timestamp (environment-specific)
CHECKPOINT_DIR = "/Workspace/Shared/.alchemy/monitoring"


def get_checkpoint_path(environment: str) -> str:
    """Get environment-specific checkpoint file path."""
    return f"{CHECKPOINT_DIR}/dlt_monitoring_checkpoint_{environment}.json"


def load_last_timestamp(environment: str, dbutils=None) -> str | None:
    """
    Load the last processed timestamp from checkpoint file.

    Args:
        environment: Environment name (dev, stage, prod)
        dbutils: Databricks dbutils object (auto-initialized if None)

    Returns:
        Last processed timestamp as ISO format string, or None if checkpoint doesn't exist
    """
    checkpoint_file = get_checkpoint_path(environment)
    try:
        if dbutils is None:
            # Import here to avoid import errors in non-Databricks environments
            from pyspark.dbutils import DBUtils

            dbutils = DBUtils(None)

        try:
            content = dbutils.fs.head(checkpoint_file)
            data = json.loads(content)
            last_ts = data.get("last_timestamp")
            if last_ts:
                logger.info(
                    f"Loaded last checkpoint timestamp for {environment}: {last_ts}"
                )
                return last_ts
        except Exception as e:
            logger.info(
                f"Checkpoint file not found or unreadable for {environment}: {e}"
            )

        return None
    except Exception as e:
        logger.warning(f"Failed to load checkpoint for {environment}: {e}")
        return None


def save_last_timestamp(environment: str, timestamp: str, dbutils=None) -> None:
    """
    Save the last processed timestamp to checkpoint file.

    Args:
        environment: Environment name (dev, stage, prod)
        timestamp: Timestamp to save (ISO format string)
        dbutils: Databricks dbutils object (auto-initialized if None)
    """
    checkpoint_file = get_checkpoint_path(environment)
    try:
        if dbutils is None:
            from pyspark.dbutils import DBUtils

            dbutils = DBUtils(None)

        # Create directory if it doesn't exist
        try:
            dbutils.fs.mkdirs(CHECKPOINT_DIR)
        except Exception:
            logger.info(f"Checkpoint directory may already exist: {CHECKPOINT_DIR}")
            pass  # Directory may already exist

        # Write checkpoint file
        checkpoint_data = {
            "last_timestamp": timestamp,
            "updated_at": datetime.utcnow().isoformat(),
            "environment": environment,
        }
        dbutils.fs.put(checkpoint_file, json.dumps(checkpoint_data), overwrite=True)
        logger.info(f"Saved checkpoint timestamp for {environment}: {timestamp}")
    except Exception as e:
        logger.warning(f"Failed to save checkpoint for {environment}: {e}")


def get_active_pipelines(workspace_client: WorkspaceClient = None) -> list[str]:
    """
    Discover all active DLT pipelines in the workspace.

    Uses Databricks Workspace API to list pipelines and filter for active ones.
    This ensures the monitoring job automatically adapts to new pipelines without
    requiring configuration changes.

    Args:
        workspace_client: WorkspaceClient instance. If None, will create one.

    Returns:
        List of active pipeline IDs in the workspace.
    """
    if workspace_client is None:
        workspace_client = WorkspaceClient()

    try:
        pipelines = list(workspace_client.pipelines.list_pipelines())

        # Filter active pipelines (IDLE, RUNNING, etc.)
        active_pipeline_ids = [
            p.pipeline_id for p in pipelines if p.state in ("IDLE", "RUNNING")
        ]

        logger.info(
            f"Discovered {len(active_pipeline_ids)} active pipelines in workspace: "
            f"{active_pipeline_ids}"
        )
        return active_pipeline_ids
    except Exception as e:
        logger.error(f"Failed to discover pipelines: {e}", exc_info=True)
        raise


def query_dlt_event_logs(
    spark: SparkSession, pipeline_ids: list[str], from_timestamp: str | None = None
) -> list[dict]:
    """
    Query DLT event logs for specified pipelines.

    Fetches all event logs from system.event_logs table for specified pipelines.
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
        # Build SQL query for event logs
        pipeline_ids_str = ", ".join([f"'{pid}'" for pid in pipeline_ids])

        # Determine time filter based on checkpoint
        if from_timestamp:
            time_filter = f"AND timestamp > '{from_timestamp}'"
            logger.info(
                f"Querying event logs from checkpoint timestamp: {from_timestamp}"
            )
        else:
            # First run
            time_filter = ""
            logger.info("No checkpoint found")

        # Safe: pipeline_ids come from trusted Databricks API (workspace_client.list_pipelines)
        # No user input involved, no SQL injection risk
        query = f"""
        SELECT
            origin.pipeline_id,
            event_type,
            message,
            timestamp,
            details
        FROM
            system.event_logs
        WHERE
            origin.pipeline_id IN ({pipeline_ids_str})
            {time_filter}
        ORDER BY timestamp DESC
        """  # noqa: S608

        logger.info(f"Querying event logs for {len(pipeline_ids)} pipelines")
        df = spark.sql(query)

        # Collect all log rows
        logs = []
        max_timestamp = None
        for row in df.collect():
            log_record = {
                "pipeline_id": row["pipeline_id"],
                "event_type": row["event_type"],
                "message": row["message"],
                "timestamp": str(row["timestamp"]),
                "details": str(row["details"]) if row["details"] else None,
            }
            logs.append(log_record)

            # Track the latest (first) timestamp since results are ordered DESC
            if max_timestamp is None:
                max_timestamp = str(row["timestamp"])

        logger.info(f"Fetched {len(logs)} event logs")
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
    monitoring_client: MonitoringClient = None,
) -> None:
    """
    Main entry point for the independent monitoring job.

    Orchestrates the complete monitoring flow:
    1. Discover active pipelines
    2. Query event logs using checkpoint
    3. Push metrics to Datadog

    This job is completely independent and cannot impact pipeline execution.

    Args:
        environment: Environment name (dev, stage, prod)
        workspace_client: WorkspaceClient for testing (auto-created if None)
        monitoring_client: MonitoringClient for testing (auto-created if None)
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
        last_timestamp = load_last_timestamp(environment)

        # Query logs from checkpoint timestamp (or initial 24-hour window if no checkpoint)
        logs = query_dlt_event_logs(
            spark, active_pipelines, from_timestamp=last_timestamp
        )

        if not logs:
            logger.warning("No logs found in event logs. Pipelines may be inactive.")
            return

        logger.info(f"Fetched {len(logs)} event logs from pipelines")

        # Step 3: Initialize Datadog client (if not provided for testing)
        if monitoring_client is None:
            logger.info("Initializing Datadog client from secret scope")
            # Note: "datadog" and "api_key" are secret scope/key names (configuration),
            # not actual credentials. Real secrets are retrieved from Databricks at runtime.
            monitoring_client = MonitoringClient.from_secret_scope(
                secret_scope="datadog",  # noqa: S106
                secret_key="api_key",  # noqa: S106
                datadog_secret_arn=None,
                aws_region="us-east-1",
                service_credential_name=None,
                dbutils=None,
            )

        # Step 4: Push logs to Datadog
        push_to_datadog(monitoring_client, logs, environment=environment)

        # Step 5: Save checkpoint (timestamp when logs were fetched)
        # Use current system time to mark when this job completed successfully
        current_timestamp = datetime.utcnow().isoformat()
        save_last_timestamp(environment, current_timestamp)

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
        choices=["dev", "stage", "prod"],
        help="Environment name (dev, stage, prod)",
    )
    args = parser.parse_args()

    try:
        main(environment=args.environment)
        sys.exit(0)
    except Exception:
        sys.exit(1)
