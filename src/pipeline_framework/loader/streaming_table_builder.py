"""
Streaming Table Builder - utilities for registering streaming tables
Platform-agnostic wrapper around streaming pipeline functions
"""

import logging
import re

import dlt
from config.pipeline_config import PipelineConfig
from pyspark import pipelines as dp
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    col,
    current_timestamp,
    expr,
    lit,
    struct,
    when,
)
from reader.base_reader import BaseReader
from transformer.base_transformer import BaseTransformer

logger = logging.getLogger(__name__)


def _table_exists_uc(spark: SparkSession, fqtn: str) -> bool:
    """
    Robust UC table existence check: supports fully qualified catalog.schema.table
    Falls back to catalog.tableExists for non-UC names.
    """
    parts = fqtn.split(".")
    try:
        parts = fqtn.split(".")
        if len(parts) == 3:
            catalog, schema, table = parts
            rows = spark.sql(
                f"SHOW TABLES IN {catalog}.{schema} LIKE '{table}'"
            ).collect()
            return len(rows) > 0
        # Fallback: DESCRIBE TABLE for 2-part or 1-part names (allowed in DLT)
        spark.sql(f"DESCRIBE TABLE {fqtn}").limit(1).collect()
        return True
    except Exception:
        return False


def _build_pk_join_expr(left: DataFrame, right: DataFrame, primary_keys: list[str]):
    return [left[pk] == right[pk] for pk in primary_keys]


def _build_pk_equality_sql(l_alias: str, r_alias: str, primary_keys: list[str]) -> str:
    return " AND ".join([f"{l_alias}.{pk} = {r_alias}.{pk}" for pk in primary_keys])


class StreamingTableBuilder:
    """Class-based utilities for building and registering streaming tables"""

    @classmethod
    def register_generic_quarantine_table(cls, catalog: str, schema: str = "system"):
        """
        Register the generic quarantine table for all pipelines
        Args:
            catalog: The catalog name (e.g., ctl_dev_silver)
            schema: The schema name (default: system)
        """
        quarantine_table_name = f"{catalog}.{schema}.quarantine_records"

        # Create the generic quarantine table with the new schema
        dp.create_streaming_table(
            name=quarantine_table_name,
            table_properties={
                "pipelines.autoOptimize.managed": "true",
                "pipelines.autoOptimize.zOrderCols": "source_table,reprocessing_id",
            },
        )

    @classmethod
    def register_streaming_table(cls, config: PipelineConfig):
        """
        Register a streaming table in the pipeline

        Args:
            config: PipelineConfig object containing table settings
        """
        # Construct full table name if catalog/schema are provided
        if config.catalog and config.schema:
            table_name = f"{config.catalog}.{config.schema}.{config.table}"
        else:
            table_name = config.table

        table_properties = config.table_properties

        layer = getattr(config, "metadata", {}).get("layer") if config else None
        if layer == "silver":
            # For silver layer, only create the main table (no per-table quarantine)
            dp.create_streaming_table(
                name=table_name,
                table_properties=table_properties,
                expect_all_or_drop={
                    "Cleaned": "error_details IS NULL",
                },
            )

        else:
            dp.create_streaming_table(
                name=table_name,
                table_properties=table_properties,
            )

    @classmethod
    def build_append_flow(
        cls,
        config: PipelineConfig,
        reader: BaseReader,
        transformer: BaseTransformer = None,
    ):
        """
        Build an append flow for streaming data

        Args:
            config: PipelineConfig object containing table settings
            reader: Reader instance to get data
            transformer: Optional transformer to apply
        """
        # Construct full table name if catalog/schema are provided
        if config.catalog and config.schema:
            target_table = f"{config.catalog}.{config.schema}.{config.table}"
        else:
            target_table = config.table

        @dp.append_flow(
            name=f"{target_table}_append_flow".replace(".", "_"), target=target_table
        )
        def append_flow():
            # Read data
            df = reader.read()

            # Apply transformation if provided
            if transformer:
                df = transformer.transform()(df)

            return df

    @classmethod
    def register_cdc_flow(
        cls,
        target: str,
        source: str,
        primary_keys: list,
        sequence_by: list = None,
        flow_name: str | None = None,
        layer: str = None,
        **kwargs,
    ):
        """
        Register a CDC (Change Data Capture) flow

        Args:
            target: Target table name
            source: Source table name or DataFrame
            primary_keys: List of primary key column names for deduplication
            sequence_by: List of column names to use for ordering changes (e.g., timestamps)
            **kwargs: Additional arguments to pass to streaming pipeline

        Returns:
            CDC flow registration result
        """
        # Prepare sequence_by column - required by CDC
        if sequence_by:
            if len(sequence_by) == 1:
                sequence_col = col(sequence_by[0])
            else:
                sequence_col = struct(*[col(c) for c in sequence_by])
        else:
            # If no sequence_by provided, use load_ts which is added by load_timestamp transformer
            sequence_col = col("load_ts")
        default_flow_name = f"{target.replace('.', '_')}_cdc_flow"
        safe_flow_name = flow_name or default_flow_name

        if layer != "bronze":
            dp.create_auto_cdc_flow(
                name=safe_flow_name,
                target=target,
                source=source,
                keys=primary_keys,
                sequence_by=sequence_col,
                except_column_list=[
                    "_change_type",
                    "_commit_version",
                    "_commit_timestamp",
                    "reprocessing_id",
                ],
            )
        else:
            dp.create_auto_cdc_flow(
                name=safe_flow_name,
                target=target,
                source=source,
                keys=primary_keys,
                sequence_by=sequence_col,
            )

    @classmethod
    def register_view(
        cls,
        config: PipelineConfig,
        reader: BaseReader,
        transformer: BaseTransformer = None,
        view_name: str = None,
        full_replay_view_name: str = None,
    ):
        """
        Register a view for querying data without storing it

        Args:
            config: PipelineConfig object containing view settings
            reader: Reader instance to get data
            transformer: Optional transformer to apply
            view_name: Required view name (cannot be None)

        Raises:
            ValueError: If view_name is None
        """
        # Validate that view_name is provided
        if view_name is None:
            raise ValueError("view_name cannot be None - a view name must be provided")
        layer = getattr(config, "metadata", {}).get("layer")

        @dp.view(
            name=view_name,
        )
        def view():
            # Read data
            df = reader.read()

            # Apply transformation if provided
            if transformer:
                df = transformer.transform()(df)

            df = df.withColumn("last_modified_time", current_timestamp())
            if layer == "bronze":
                df = df.withColumn("reprocessing_id", lit(None).cast("string"))

            return df

    @classmethod
    def quarantine_merge_flow(
        cls,
        generic_quarantine_table: str,
        source: str,
        config: "PipelineConfig",
        transformer: "BaseTransformer" = None,
        condition: str | None = None,
        flow_name: str | None = None,
    ):
        """
        Builds a merge flow that serializes failed records to the generic quarantine table.
        This replaces the per-table quarantine approach with a single generic table.
        """
        if not generic_quarantine_table or not source:
            raise ValueError("Generic quarantine table and source cannot be empty")

        proposed_name = flow_name or f"quarantine_merge_from_{config.table}"
        safe_name = re.sub(r"[^A-Za-z0-9_]", "_", proposed_name)

        # Note: Using dlt.apply_changes is the DLT way to perform Upserts
        @dp.view(name=f"{safe_name}_prepared")
        def prepare_data():
            from pyspark.sql.functions import struct, to_json

            spark = (
                SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()
            )

            # 1. Load Data (SQL or Table)
            src = source.strip()
            is_sql = bool(re.match(r"(?is)^\(?\s*select\b", src))
            df = spark.sql(src) if is_sql else dlt.read_stream(src)

            # 2. Apply Transformer and Filter
            if transformer:
                df = transformer.transform()(df)

            if condition and condition.strip():
                df = df.filter(condition)

            # Generate reprocessing_id for new failures
            df = df.withColumn(
                "reprocessing_id",
                when(
                    col("error_details").isNotNull() & col("reprocessing_id").isNull(),
                    expr("uuid()"),
                ).otherwise(col("reprocessing_id")),
            )

            # Filter to only include records that should go to quarantine
            quarantine_filter = (
                "(error_details IS NOT NULL) OR (reprocessing_id IS NOT NULL)"
            )
            df = df.filter(quarantine_filter)

            # Apply recovery status logic
            df = df.withColumn(
                "recovery_status",
                when(
                    col("reprocessing_id").isNotNull() & col("error_details").isNull(),
                    lit("success"),
                )
                .when(col("error_details").isNotNull(), lit("failed"))
                .otherwise(lit("initial")),
            ).withColumn("last_modified_time", current_timestamp())

            # Serialize the entire record to JSON for schema-agnostic storage
            # Get all columns except quarantine-specific ones for the record_data
            all_columns = df.columns
            quarantine_columns = [
                "error_details",
                "recovery_status",
                "reprocessing_id",
                "last_modified_time",
            ]
            record_columns = [
                col for col in all_columns if col not in quarantine_columns
            ]

            # Create the record_data JSON from all non-quarantine columns
            if record_columns:
                record_struct = struct(*[col(c) for c in record_columns])
                df = df.withColumn("record_data", to_json(record_struct))
            else:
                df = df.withColumn("record_data", lit("{}"))

            # Add source identification columns
            df = df.withColumn("source_table", lit(config.table))
            df = df.withColumn("source_catalog", lit(config.catalog or ""))
            df = df.withColumn("source_schema", lit(config.schema or ""))

            # Add pipeline execution context
            df = df.withColumn("pipeline_name", lit(f"{config.table}_pipeline"))
            df = df.withColumn(
                "job_run_id", lit("")
            )  # To be populated from DLT context
            df = df.withColumn(
                "pipeline_id", lit("")
            )  # To be populated from DLT context
            df = df.withColumn("environment", lit(getattr(config, "env", "dev")))

            # Select only the columns for the generic quarantine table
            quarantine_columns_final = [
                "source_table",
                "source_catalog",
                "source_schema",
                "record_data",
                "error_details",
                "recovery_status",
                "reprocessing_id",
                "last_modified_time",
                "pipeline_name",
                "job_run_id",
                "pipeline_id",
                "environment",
            ]

            df = df.select(*quarantine_columns_final)

            # Cleanup reserved columns
            reserved = ["_change_type", "_commit_version", "_commit_timestamp"]
            cols_to_remove = [c for c in reserved if c in df.columns]
            if cols_to_remove:
                df = df.drop(*cols_to_remove)

            return df

        # 4. DLT Apply Changes (The Upsert)
        # Important: We must include both source_table and reprocessing_id in the keys
        dlt.apply_changes(
            name=f"{safe_name}_cdc",
            target=generic_quarantine_table,
            source=f"{safe_name}_prepared",
            keys=["source_table", "reprocessing_id"],  # Composite key for generic table
            sequence_by=col("last_modified_time"),
            stored_as_scd_type=1,
        )

    @classmethod
    def register_quarantine_ready_view(
        cls,
        config,
        transformer,
        view_name: str,
        extra_condition: str | None = None,  # e.g. "processed_at IS NULL"
        q_table_override: str | None = None,  # when you want to pass a specific source
    ) -> str:
        """
        Registers a view that:
          - reads the quarantine table/view,
          - filters recover_status='ready' (+ optional condition),
          - drops quarantine-only cols,
          - re-applies the full silver transformer pipeline.

        The resulting view can be used as the 'source' for a CDC flow that merges into silver.
        """

        # Derive quarantine table name - use generic table for new architecture
        if q_table_override:
            q_source = q_table_override
        else:
            # Use generic quarantine table
            # if config.catalog:
            q_source = "ctl_external_contractors_v4c_silver.system.quarantine_records"
            # else:
            #     q_source = "system.quarantine_records"
        safe_view_name = re.sub(r"[^A-Za-z0-9_]", "_", view_name)

        try:

            @dp.view(name=safe_view_name)
            def quarantine_ready_view():
                from utils.quarantine_manager import QuarantineManager

                # For generic quarantine table, we need to filter by source_table
                source_condition = f"source_table = '{config.table}'"
                if extra_condition:
                    combined_condition = f"({source_condition}) AND ({extra_condition})"
                else:
                    combined_condition = source_condition

                df = QuarantineManager.build_ready_replay_df(
                    source=q_source,
                    transformer=transformer,
                    extra_condition=combined_condition,
                    streaming=True,  # continuous replay
                )

                if df is not None:
                    ready_df = df.withColumn(
                        "recovery_status", lit("reprocessing")
                    ).withColumn("reprocessed_flag", lit(True))

                    if "enqueue_time" in ready_df.columns:
                        ready_df = ready_df.withColumn(
                            "enqueue_time", col("enqueue_time").cast("string")
                        )

                    return ready_df
                else:
                    # Return empty dataframe with correct schema
                    spark = SparkSession.getActiveSession()
                    target_table_fqn = (
                        f"`{config.catalog}`.`{config.schema}`.`{config.table}`"
                    )
                    target_schema = spark.table(target_table_fqn).schema
                    return spark.createDataFrame([], schema=target_schema)

        except Exception:
            from utils.quarantine_manager import QuarantineManager

            # For generic quarantine table, we need to filter by source_table
            source_condition = f"source_table = '{config.table}'"
            if extra_condition:
                combined_condition = f"({source_condition}) AND ({extra_condition})"
            else:
                combined_condition = source_condition

            df = QuarantineManager.build_ready_replay_df(
                source=q_source,
                transformer=transformer,
                extra_condition=combined_condition,
                streaming=False,  # temp view works in batch mode
            )
            if df is None:
                spark = SparkSession.getActiveSession()
                # Use the schema of the table we are eventually merging into
                target_table_fqn = (
                    f"`{config.catalog}`.`{config.schema}`.`{config.table}`"
                )
                target_schema = spark.table(target_table_fqn).schema
                return spark.createDataFrame([], schema=target_schema)
            ready_df = df.withColumn("recovery_status", lit("reprocessing")).withColumn(
                "reprocessed_flag", lit(True)
            )
            ready_df.createOrReplaceTempView(safe_view_name)
            if transformer:
                ready_df = transformer.transform()(ready_df)

        return safe_view_name
