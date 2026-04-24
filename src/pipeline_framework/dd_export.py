"""
Datadog Event Export DLT Pipeline

This notebook implements a dynamic, real-time monitoring solution for Alchemy DLT pipelines:

1. Discovers all event log tables in the monitoring_logs schema (created by DLT pipelines)
2. Streams data from all discovered tables using spark.readStream.table()
3. Unions them into a single streaming table
4. Transforms and exports events to Datadog via the MonitoringClient

Key Features:
- Fully dynamic: No hardcoded table lists
- Real-time: Processes events as they arrive in event logs
- Resilient: Handles table discovery failures gracefully
- Extensible: Automatically picks up new pipelines without code changes

Architecture:
Each pipeline with event_log configuration automatically publishes to:
  main.monitoring_logs.log_<pipeline_name>_<target>

This notebook discovers all such tables and creates a unified stream.
"""

import logging
import os
import sys

import dlt
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    col,
)

# Add parent directory to path for imports
sys.path.append(os.path.abspath(".."))
from utils.monitoring.monitoring_client import MonitoringClient  # noqa: F401

# Configure logging
logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO)


def read_event_log_streams() -> list[DataFrame]:
    """
    Read streaming DataFrames from all discovered event log tables.

    Discovers tables from the specified catalog.schema and streams from each.
    Each event log table is streamed independently and will be unioned together.

    Args:
        catalog: Catalog name where event logs are stored (default: main)
        schema: Schema name where event logs are stored (default: monitoring_logs)

    Returns:
        List of streaming DataFrames, one per event log table
    """
    spark = SparkSession.getActiveSession()

    env = spark.conf.get("bundle_env", "dev")
    catalog = f"ctl_{env}_silver"
    schema = "monitoring_logs"

    try:
        # Use spark.sql to list all tables in the specified schema
        # Filter for tables matching the log_* pattern
        tables_df = spark.sql(f"SHOW TABLES IN {catalog}.{schema}")
        event_log_tables = [
            row.tableName
            for row in tables_df.collect()
            if row.tableName.startswith("log_")
        ]

        if not event_log_tables:
            logger.warning(f"No event log tables found in {catalog}.{schema} schema.")
            return []

        logger.info(
            f"Discovered {len(event_log_tables)} event log tables in {catalog}.{schema}: {event_log_tables}"
        )

    except Exception as e:
        logger.error(
            f"Failed to discover event log tables in {catalog}.{schema}: {e}",
            exc_info=True,
        )
        return []

    streaming_dfs = []

    for table_name in event_log_tables:
        try:
            full_table_name = f"{catalog}.{schema}.{table_name}"
            logger.info(f"Reading stream from {full_table_name}")

            # Use spark.readStream for continuous reading
            df = spark.readStream.table(full_table_name)

            # Add metadata column to track source pipeline
            df_with_source = df.withColumn("source_table", col(f"'{table_name}'"))
            streaming_dfs.append(df_with_source)

        except Exception as e:
            logger.warning(
                f"Failed to read stream from {table_name}: {e}. Continuing..."
            )

    return streaming_dfs


def union_event_logs(streaming_dfs: list[DataFrame]) -> DataFrame:
    """
    Union all event log DataFrames into a single stream.

    Handles schema alignment by selecting common columns across all tables.

    Args:
        streaming_dfs: List of streaming DataFrames to union

    Returns:
        Single unified streaming DataFrame
    """
    if not streaming_dfs:
        logger.error("No streaming DataFrames to union")
        return None

    if len(streaming_dfs) == 1:
        logger.info("Only one event log table found, no union needed")
        return streaming_dfs[0]

    try:
        # Union all DataFrames (schema alignment happens automatically)
        unioned_df = streaming_dfs[0]
        for df in streaming_dfs[1:]:
            unioned_df = unioned_df.unionByName(df, allowMissingColumns=True)

        logger.info(f"Successfully unioned {len(streaming_dfs)} event log streams")
        return unioned_df

    except Exception as e:
        logger.error(f"Failed to union event log streams: {e}", exc_info=True)
        raise


def push_to_datadog_batch(
    batch_df: DataFrame, batch_id: int, environment: str = "dev"
) -> None:
    """
    Push a batch of DLT event logs to Datadog via MonitoringClient.

    This function is designed to be called from foreachBatch in streaming contexts.
    Transforms each row into Datadog-compatible format and sends to Datadog API.

    Args:
        batch_df: Batch DataFrame of event log records
        batch_id: Batch identifier (provided by foreachBatch)
        environment: Environment name (dev, stage, prod) for tagging
    """
    try:
        # Collect batch rows into Python objects
        rows = batch_df.collect()
        if not rows:
            logger.warning(f"Batch {batch_id} collected no rows")
            return

        # Transform logs into Datadog-compatible format
        entries = []
        for row in rows:
            try:
                # Convert Row to dict to use .get() method
                row_dict = row.asDict()

                entry = {
                    "ddsource": "databricks",
                    "service": "AlchemyTest",
                    "env": environment,
                    "pipeline_id": row_dict.get("origin", {}).pipeline_id,
                    "event_type": row_dict.get("event_type"),
                    "message": row_dict.get("message"),
                    "timestamp": str(row_dict.get("timestamp")),
                    "details": [row_dict.get("details")]
                    if row_dict.get("details")
                    else [],
                    "tags": row_dict.get("_datadog_tags", ""),
                }
                entries.append(entry)
            except Exception as e:
                logger.warning(f"Failed to transform row in batch {batch_id}: {e}")
                raise

        if not entries:
            logger.warning(f"No valid entries to push in batch {batch_id}")
            return

        # Initialize Datadog client
        spark = SparkSession.getActiveSession()

        datadog_secret_arn = spark.conf.get("datadog_secret_arn")
        aws_region = spark.conf.get("aws_region", "us-east-1")
        service_credential_name = spark.conf.get("service_credential_name")

        # Try to import dbutils for Databricks secrets
        try:
            from pyspark.dbutils import DBUtils

            dbutils = DBUtils(spark)
        except Exception as e:
            logger.warning(f"Failed to initialize dbutils: {e}")
            dbutils = None

        # Create monitoring client
        monitoring_client = MonitoringClient.from_secret_scope(
            secret_scope="datadog",  # noqa: S106
            secret_key="api-key",  # noqa: S106
            datadog_secret_arn=datadog_secret_arn,
            aws_region=aws_region,
            service_credential_name=service_credential_name,
            dbutils=dbutils,
        )

        # Push to Datadog
        logger.info(f"Pushing {len(entries)} event logs to Datadog (batch {batch_id})")
        monitoring_client.push_metrics(entries)
        logger.info(
            f"Successfully pushed {len(entries)} logs to Datadog (batch {batch_id})"
        )

    except Exception as e:
        raise Exception(
            f"Failed to push batch {batch_id} to Datadog: {e}. "
            f"Events will be retained in datadog_export_queue for retry."
        ) from e


# Declare the streaming table
dlt.create_streaming_table(
    name="unified_event_logs",
    comment="Real-time unified stream of all DLT pipeline event logs",
    partition_cols=None,
    table_properties={
        "quality": "bronze",
        "description": "Combines event logs from all active DLT pipelines",
    },
)


# Define the data flow for the streaming table
@dlt.append_flow(
    target="unified_event_logs",
)
def unified_event_logs_flow() -> DataFrame:
    """
    Main DLT streaming table that combines all pipeline event logs.

    This table:
    - Discovers event log tables dynamically
    - Streams events from all pipelines in real-time
    - Transforms data for Datadog integration
    - Handles late-arriving events and schema evolution
    """
    logger.info("Starting unified_event_logs streaming table")

    spark = SparkSession.getActiveSession()
    env = spark.conf.get("bundle_env", "dev")
    catalog = f"ctl_{env}_silver"
    schema = "monitoring_logs"

    try:
        # List tables from the catalog and schema
        tables_df = spark.sql(f"SHOW TABLES IN {catalog}.{schema}")
        event_log_tables = [
            row.tableName
            for row in tables_df.collect()
            if row.tableName.startswith("log_")
        ]
    except Exception as e:
        raise ValueError(
            f"Failed to list tables in {catalog}.{schema}: {e}. "
            f"Check that catalog and schema exist and are accessible."
        ) from e

    if not event_log_tables:
        raise ValueError(
            f"No event log tables found in {catalog}.{schema}. "
            f"Ensure DLT pipelines have been created with event_log configuration."
        )

    logger.info(
        f"Discovered {len(event_log_tables)} event log tables: {event_log_tables}"
    )

    if not event_log_tables:
        raise ValueError(
            f"No event log tables found in {catalog}.{schema}. "
            f"Ensure DLT pipelines have been created with event_log configuration."
        )

    # Create streaming DataFrames using spark.readStream (recommended for DLT)
    # This ensures proper streaming semantics and micro-batch handling
    streaming_dfs = []
    for table_name in event_log_tables:
        # Use SQL STREAM() function to handle table names with special characters
        # Table name is already validated to start with 'log_' and is backtick-escaped
        query = f"SELECT * FROM STREAM(`{table_name}`)"  # noqa: S608
        df = spark.sql(query).withColumn("source_table", col(table_name))
        streaming_dfs.append(df)

    # Union all discovered streams
    unified_df = streaming_dfs[0]
    for df in streaming_dfs[1:]:
        unified_df = unified_df.unionByName(df, allowMissingColumns=True)

    logger.info("unified_event_logs table created successfully")
    return unified_df


# =============================================================================
# DATADOG EXPORT (foreach_batch_sink)
# =============================================================================
# This sink is triggered for each micro-batch of unified_event_logs
# and pushes events to Datadog via MonitoringClient.
# =============================================================================


@dlt.foreach_batch_sink(name="datadog_sink")
def push_to_datadog(batch_df: DataFrame, batch_id: int) -> None:
    """
    DLT sink that pushes events to Datadog.

    This function is triggered for every micro-batch appended to the
    unified_event_logs table. foreach_batch_sink receives a standard Batch DataFrame
    and writes to an external system (Datadog in this case).
    """
    # Check if batch is empty before processing
    if batch_df.isEmpty():
        logger.info(f"Batch {batch_id}: Empty batch, skipping Datadog push")
        return

    logger.info(f"Batch {batch_id}: Processing micro-batch for Datadog export")

    try:
        spark = SparkSession.getActiveSession()
        environment = spark.conf.get("bundle_env", "dev")

        # Reuse existing batch logic
        push_to_datadog_batch(batch_df, batch_id=batch_id, environment=environment)

    except Exception as e:
        logger.error(
            f"Batch {batch_id}: CRITICAL - Failed to push to Datadog: {e}",
            exc_info=True,
        )
        raise


# Flow that routes data to the datadog_sink
@dlt.append_flow(name="route_to_datadog", target="datadog_sink")
def route_to_datadog() -> DataFrame:
    """
    Routes unified event logs to the Datadog sink.
    """
    return dlt.read_stream("unified_event_logs")
