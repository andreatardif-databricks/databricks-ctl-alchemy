"""
Streaming Table Builder - utilities for registering streaming tables
Platform-agnostic wrapper around streaming pipeline functions
"""

import logging
import re

import dlt
from config.pipeline_config import PipelineConfig
from pyspark import pipelines as dp
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    current_timestamp,
    expr,
    lit,
    struct,
)
from reader.base_reader import BaseReader
from transformer.base_transformer import BaseTransformer

logger = logging.getLogger(__name__)


class StreamingTableBuilder:
    """Class-based utilities for building and registering streaming tables"""

    @classmethod
    def register_generic_reprocessing_table(cls, catalog: str, schema: str = "system"):
        """
        Register the generic reprocessing table for all pipelines
        Args:
            catalog: The catalog name (e.g., ctl_dev_silver)
            schema: The schema name (default: system)
        """
        reprocessing_table_name = f"{catalog}.{schema}.reprocessing_records"

        # Create the generic reprocessing table with the new schema
        dp.create_streaming_table(
            name=reprocessing_table_name,
            table_properties={
                "pipelines.autoOptimize.managed": "true",
                "pipelines.autoOptimize.zOrderCols": "source_table",
            },
        )

    @classmethod
    def register_streaming_table(cls, config: PipelineConfig):
        """
        Register a streaming table in the pipeline

        Args:
            config: PipelineConfig object containing table settings
        """
        layer = getattr(config, "metadata", {}).get("layer")
        # Construct full table name if catalog/schema are provided
        if config.catalog and config.schema and layer == "silver":
            table_name = f"{config.catalog}.{config.schema}.{config.table}"
            quarantine_table_name = (
                f"{config.catalog}.{config.schema}.{config.table}_quarantine"
            )
        else:
            table_name = config.table
            quarantine_table_name = f"{config.table}_quarantine"

        table_properties = config.table_properties

        layer = getattr(config, "metadata", {}).get("layer") if config else None
        if layer == "silver":
            dp.create_streaming_table(name=quarantine_table_name)
            dp.create_streaming_table(
                name=table_name,
                table_properties=table_properties,
                expect_all_or_drop={
                    "Cleaned": "error_details IS NULL",
                },
            )
        elif layer == "bronze":
            # Bronze layer: Add expectation to monitor for rescued data
            # This alerts when malformed records are captured but doesn't drop them
            dp.create_streaming_table(
                name=table_name,
                table_properties=table_properties,
                expect_all={
                    "no_rescued_data": "_rescued_data IS NULL",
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
        apply_as_truncates: str = None,
        apply_as_deletes: str | None = None,
        except_column_list: list = None,
        stored_as_scd_type: int = 1,
        flow_name: str | None = None,
        layer: str = None,
        **kwargs,
    ):
        """
        Register a CDC (Change Data Capture) flow using AUTO CDC API

        This uses dp.create_auto_cdc_flow() which automatically handles:
        - Reading from CDF-enabled source tables
        - Processing INSERT/UPDATE/DELETE operations based on _change_type
        - Handling out-of-sequence records

        Args:
            target: Target table name
            source: Source view name (NOT the raw table - use a view)
            primary_keys: List of primary key column names for deduplication
            sequence_by: List of column names to use for ordering changes (e.g., timestamps)
            apply_as_truncates: Expression for identifying truncate operations (optional)
            apply_as_deletes: Expression for identifying delete operations (optional)
            except_column_list: Columns to exclude from target (e.g., ["operation", "sequenceNum"])
            stored_as_scd_type: 1 for SCD Type 1 (default), 2 for SCD Type 2
            **kwargs: Additional arguments to pass to streaming pipeline

        Returns:
            CDC flow registration result
        """
        table_name_only = target.split(".")[-1]
        # Create flow name from target table name
        default_flow_name = f"{table_name_only}_{layer}_cdc_flow"
        safe_flow_name = flow_name or default_flow_name

        # Prepare sequence_by column - required by CDC
        if sequence_by:
            if len(sequence_by) == 1:
                sequence_col = col(sequence_by[0])
            else:
                sequence_col = struct(*[col(c) for c in sequence_by])
        else:
            # If no sequence_by provided, use load_ts which is added by load_timestamp transformer
            sequence_col = col("load_ts")

        # Build parameters for create_auto_cdc_flow
        cdc_params = {
            "flow_name": safe_flow_name,
            "target": target,
            "source": source,
            "keys": primary_keys,
            "sequence_by": sequence_col,
            "stored_as_scd_type": stored_as_scd_type,
        }

        if apply_as_truncates:
            cdc_params["apply_as_truncates"] = expr(apply_as_truncates)

        if apply_as_deletes:
            cdc_params["apply_as_deletes"] = expr(apply_as_deletes)

        if except_column_list:
            cdc_params["except_column_list"] = except_column_list

        exclude_cols = except_column_list or []
        if layer != "bronze":
            exclude_cols.extend(
                [
                    "_change_type",
                    "_commit_version",
                    "_commit_timestamp",
                ]
            )

        cdc_params["except_column_list"] = exclude_cols

        # Use dp.create_auto_cdc_flow() - this is the AUTO CDC API
        # It automatically detects and processes CDF from the source
        dp.create_auto_cdc_flow(**cdc_params)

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

            return df

    @classmethod
    def quarantine_merge_flow(
        cls,
        target: str,
        source: str,  # view/table name
        config: "PipelineConfig",
        reader: "BaseReader" = None,
        transformer: "BaseTransformer" = None,
        condition: str | None = None,  # SQL predicate e.g. "error_details IS NULL"
        flow_name: str | None = None,  # optional custom name
    ):
        """
        Build an append flow that reads from a view (or SQL), applies an optional
        transformer and condition, and appends to the target.

        Args:
            target: Fully-qualified target table (or simple name if not using UC)
            source: View/table name or a SELECT SQL statement
            config: PipelineConfig (kept for consistency)
            reader: Optional, unused if 'source' is a view/SQL
            transformer: Optional transformer to apply
            condition: Optional SQL predicate string, e.g., "error_details IS NULL"
            flow_name: Optional explicit flow name
            Builds a merge flow that updates recovery_status based on reprocessing success/failure and inserts new records.
        """

        if not target or not source:
            raise ValueError("Target and source cannot be empty")

        # Auto-generate a readable, safe flow name
        proposed_name = flow_name or f"{target}_merge_from_{source}"
        safe_name = re.sub(r"[^A-Za-z0-9_]", "_", proposed_name)

        # Note: Using dlt.apply_changes is the DLT way to perform Upserts
        @dp.view(name=f"{safe_name}_prepared")
        def prepare_data():
            # 1. Load Data (SQL or Table)
            src = source.strip()
            is_sql = bool(re.match(r"(?is)^\(?\s*select\b", src))
            df = config.spark.sql(src) if is_sql else dlt.read_stream(src)
            # 2. Apply Transformer and Filter
            if transformer:
                df = transformer.transform()(df)
            quarantine_filter = "error_details IS NOT NULL"
            df = df.filter(quarantine_filter)

            df = df.withColumn("last_modified_time", current_timestamp())

            # Cleanup reserved columns
            reserved = ["_change_type", "_commit_version", "_commit_timestamp"]
            cols_to_remove = [c for c in reserved if c in df.columns]
            if cols_to_remove:
                df = df.drop(*cols_to_remove)
            return df

        # 4. DLT Apply Changes (The Upsert)

        dlt.apply_changes(
            target=target,
            source=f"{safe_name}_prepared",
            keys=config.primary_keys,
            sequence_by=col("last_modified_time"),
            stored_as_scd_type=1,
        )

    @classmethod
    def register_reprocessing_ready_view(
        cls,
        config,
        transformer,
        view_name: str,
        extra_condition: str | None = None,  # e.g. "processed_at IS NULL"
        reprocessing_table_override: str
        | None = None,  # when you want to pass a specific source
    ) -> str:
        """
        Registers a view that:
          - reads the quarantine table/view,
          - filters recover_status='ready' (+ optional condition),
          - drops quarantine-only cols,
          - re-applies the full silver transformer pipeline.
        The resulting view can be used as the 'source' for a CDC flow that merges into silver.
        """

        # Derive quarantine table name if not explicitly provided
        if reprocessing_table_override:
            reprocessing_source = reprocessing_table_override
        else:
            if config.catalog and config.schema:
                reprocessing_source = f"{config.catalog}.system.reprocessing_records"
            else:
                reprocessing_source = "reprocessing_records"
        safe_view_name = re.sub(r"[^A-Za-z0-9_]", "_", view_name)

        try:

            @dp.view(name=safe_view_name)
            def quarantine_ready_view():
                from utils.reprocessing_manager import ReprocessingManager

                # For generic quarantine table, we need to filter by source_table
                source_condition = f"source_table = '{config.table}'"
                if extra_condition:
                    combined_condition = f"({source_condition}) AND ({extra_condition})"
                else:
                    combined_condition = source_condition

                df = ReprocessingManager.build_reprocessing_df(
                    source=reprocessing_source,
                    transformer=transformer,
                    extra_condition=combined_condition,
                    streaming=True,  # continuous replay
                )

                if df is not None:
                    ready_df = (
                        df.withColumn("recovery_status", lit("reprocessing"))
                        .withColumn("reprocessed_flag", lit(True))
                        .withColumn("last_modified_time", current_timestamp())
                    )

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
            from utils.reprocessing_manager import ReprocessingManager

            # For generic quarantine table, we need to filter by source_table
            source_condition = f"source_table = '{config.table}'"
            if extra_condition:
                combined_condition = f"({source_condition}) AND ({extra_condition})"
            else:
                combined_condition = source_condition

            df = ReprocessingManager.build_reprocessing_df(
                source=reprocessing_source,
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
