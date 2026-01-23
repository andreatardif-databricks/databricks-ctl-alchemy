"""
Streaming Table Builder - utilities for registering streaming tables
Platform-agnostic wrapper around streaming pipeline functions
"""

import re

from config.pipeline_config import PipelineConfig
from pyspark import pipelines as dp
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, struct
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
            q_table_name = f"{config.catalog}.{config.schema}.{config.table}_quarantine"
        else:
            table_name = config.table
            q_table_name = f"{config.table}_quarantine"

        table_properties = config.table_properties

        dp.create_streaming_table(
            name=table_name,
            table_properties=table_properties,
            expect_all_or_drop={
                "Cleaned": "error_details IS NULL",
            },
        )
        dp.create_streaming_table(name=q_table_name)

        # Create quarantine table only if enabled and quarantine_table name is provided
        # if config.enable_quarantine and config.quarantine_table:
        #     if config.catalog and config.schema:
        #         q_table_name = f"{config.catalog}.{config.schema}.{config.quarantine_table}"
        #     else:
        #         q_table_name = config.quarantine_table
        #     dp.create_streaming_table(name=q_table_name)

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

        dp.create_auto_cdc_flow(
            flow_name=f"{target.replace('.', '_')}_cdc_flow",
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
    def register_filtered_view(
        cls,
        source_view: str,
        filtered_view_name: str,
        condition: str,
    ):
        """
        Register a filtered view that applies a WHERE condition to a source view

        Args:
            source_view: Name of the source view/table to filter
            filtered_view_name: Name for the new filtered view
            condition: SQL condition to apply (e.g., "error_details IS NULL")
        """

        @dp.view(
            name=filtered_view_name,
        )
        def filtered_view():
            spark = SparkSession.getActiveSession()
            if spark is None:
                spark = SparkSession.builder.getOrCreate()

            # Read from source view and apply condition
            return spark.readStream.table(source_view).filter(condition)

    @classmethod
    def quarantine_append_flow(
        cls,
        target: str,
        source: str,  # view/table name OR a SELECT SQL string
        config: "PipelineConfig",
        reader: "BaseReader" = None,  # kept for parity; not required if reading from view/sql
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
            # Treat as SQL if it looks like a SELECT (with or without wrapping parens)
            is_sql = bool(re.match(r"(?is)^\(?\s*select\b", src))

            # 1) Read from the view/table or run the SQL
            if is_sql:
                df = spark.sql(src)
            else:
                # assumes 'source' is a registered view or existing table
                # Use readStream for streaming views in DLT pipelines
                try:
                    df = spark.readStream.table(src)
                except Exception:
                    # Fallback to regular table read if readStream fails
                    df = spark.table(src)

            # 2) Apply transformation if provided
            if transformer:
                df = transformer.transform()(df)

            # 3) Apply condition (SQL predicate) if provided
            if condition and condition.strip():
                df = df.filter(condition)

            # 4) Return the dataframe to be appended to 'target'
            return df
