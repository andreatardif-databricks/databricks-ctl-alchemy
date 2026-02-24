"""
Streaming Table Builder - utilities for registering streaming tables
Platform-agnostic wrapper around streaming pipeline functions
"""

import re

from config.pipeline_config import PipelineConfig
from pyspark import pipelines as dp
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, expr, lit, struct
from reader.base_reader import BaseReader
from transformer.base_transformer import BaseTransformer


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

        # Create flow name from target table name
        flow_name = f"{target}_cdc_flow"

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
            "flow_name": flow_name,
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

            return df

    @classmethod
    def quarantine_append_flow(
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
        """
        if not target:
            raise ValueError("target cannot be empty")
        if not source:
            raise ValueError("source cannot be empty")

        # Auto-generate a readable, safe flow name
        proposed_name = flow_name or f"{target}_append_from_{source}"
        safe_name = re.sub(r"[^A-Za-z0-9_]", "_", proposed_name)

        @dp.append_flow(name=safe_name, target=target)
        def append_flow():
            spark = SparkSession.getActiveSession()
            if spark is None:
                spark = SparkSession.builder.getOrCreate()

            src = source.strip()
            is_sql = bool(re.match(r"(?is)^\(?\s*select\b", src))

            if is_sql:
                df = spark.sql(src)
            else:
                # assumes 'source' is a registered view or existing table
                try:
                    df = spark.readStream.table(src)
                except Exception:
                    # Fallback to regular table read if readStream fails
                    df = spark.table(src)

            if transformer:
                df = transformer.transform()(df)

            if condition and condition.strip():
                df = df.filter(condition)

            df = df.withColumn(
                "recovery_status",
                lit("pending").cast("string"),
            )

            return df
