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
    def register_streaming_table(cls, config: PipelineConfig):
        """
        Register a streaming table in the pipeline

        Args:
            config: PipelineConfig object containing table settings
        """
        # Construct full table name if catalog/schema are provided
        if config.catalog and config.schema:
            table_name = f"{config.catalog}.{config.schema}.{config.table}"
            q_table_name = f"{config.catalog}.{config.schema}.{config.table}_quarantine"
        else:
            table_name = config.table
            q_table_name = f"{config.table}_quarantine"

        table_properties = config.table_properties

        layer = getattr(config, "metadata", {}).get("layer") if config else None
        if layer == "silver":
            dp.create_streaming_table(
                name=table_name,
                table_properties=table_properties,
                expect_all_or_drop={
                    "Cleaned": "error_details IS NULL",
                },
            )
            # dp.create_streaming_table(name=q_table_name)
            dp.create_streaming_table(name=q_table_name)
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
        target: str,
        source: str,
        config: "PipelineConfig",
        # keys: list,  # Primary keys needed for the merge
        transformer: "BaseTransformer" = None,
        condition: str | None = None,
        flow_name: str | None = None,
    ):
        """
        Builds a merge flow that updates recovery_status based on reprocessing success/failure and inserts new records.
        """
        if not target or not source:
            raise ValueError("Target and source cannot be empty")

        proposed_name = flow_name or f"{target}_merge_from_{source}"
        safe_name = re.sub(r"[^A-Za-z0-9_]", "_", proposed_name)

        # Note: Using dlt.apply_changes is the DLT way to perform Upserts
        @dp.view(name=f"{safe_name}_prepared")
        def prepare_data():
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
            # if condition and condition.strip():
            #     df = df.filter(condition)
            df = df.withColumn(
                "reprocessing_id",
                when(
                    col("error_details").isNotNull() & col("reprocessing_id").isNull(),
                    expr("uuid()"),
                ).otherwise(col("reprocessing_id")),
            )

            # 2. UPDATE THE FILTER CONDITION
            # We must allow rows where reprocessing_id exists, even if error_details is now NULL
            # This ensures "Success" updates reach the quarantine table.
            quarantine_filter = (
                "(error_details IS NOT NULL) OR (reprocessing_id IS NOT NULL)"
            )
            df = df.filter(quarantine_filter)

            # 3. Now apply the status logic
            df = df.withColumn(
                "recovery_status",
                when(
                    col("reprocessing_id").isNotNull() & col("error_details").isNull(),
                    lit("success"),
                )
                .when(col("error_details").isNotNull(), lit("failed"))
                .otherwise(lit("initial")),
            ).withColumn("last_modified_time", current_timestamp())

            # Cleanup reserved columns
            reserved = ["_change_type", "_commit_version", "_commit_timestamp"]
            cols_to_remove = [c for c in reserved if c in df.columns]
            if cols_to_remove:
                df = df.drop(*cols_to_remove)

            return df

        # 4. DLT Apply Changes (The Upsert)
        # Important: We must include 'reprocessing_id' in the keys to ensure
        # the merge closes the loop correctly.
        dlt.apply_changes(
            target=target,
            source=f"{safe_name}_prepared",
            keys=["reprocessing_id"],  # This is now our primary join key for Quarantine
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

        # Derive quarantine table name if not explicitly provided
        if q_table_override:
            q_source = q_table_override
        else:
            if config.catalog and config.schema:
                q_source = f"ctl_external_contractors_v4c_silver.{config.schema}.{config.table}_quarantine"
            else:
                q_source = f"{config.table}_quarantine"
        q_source = (
            f"ctl_external_contractors_v4c_silver.chimeradb.{config.table}_quarantine"
        )
        safe_view_name = re.sub(r"[^A-Za-z0-9_]", "_", view_name)

        try:

            @dp.view(name=safe_view_name)
            def quarantine_ready_view():
                from utils.quarantine_manager import QuarantineManager

                df = QuarantineManager.build_ready_replay_df(
                    source=q_source,
                    transformer=transformer,
                    extra_condition=extra_condition,
                    streaming=True,  # continuous replay
                )
                # if df is None:
                #     spark = SparkSession.getActiveSession()
                #     # Use the schema of the table we are eventually merging into
                #     target_schema = spark.table(f"{config.catalog}.{config.schema}.{config.table}").schema
                #     return spark.createDataFrame([], schema=target_schema)

                ready_df = (
                    df.filter("lower(recovery_status) = 'ready'")
                    .withColumn("recovery_status", lit("reprocessing"))
                    .withColumn("reprocessed_flag", lit(True))
                )

                if "enqueue_time" in ready_df.columns:
                    ready_df = ready_df.withColumn(
                        "enqueue_time", col("enqueue_time").cast("string")
                    )

                # if transformer:
                #     ready_df = transformer.transform()(ready_df)

                return ready_df

        except Exception:
            from utils.quarantine_manager import QuarantineManager

            df = QuarantineManager.build_ready_replay_df(
                source=q_source,
                transformer=transformer,
                extra_condition=extra_condition,
                streaming=False,  # temp view works in batch mode
            )
            if df is None:
                spark = SparkSession.getActiveSession()
                # Use the schema of the table we are eventually merging into
                target_schema = spark.table(
                    f"{config.catalog}.{config.schema}.{config.table}"
                ).schema
                return spark.createDataFrame([], schema=target_schema)
            ready_df = (
                df.filter("lower(recovery_status) = 'ready'")
                .withColumn("recovery_status", lit("reprocessing"))
                .withColumn("reprocessed_flag", lit(True))
            )
            ready_df.createOrReplaceTempView(safe_view_name)
            if transformer:
                ready_df = transformer.transform()(ready_df)

        return safe_view_name
