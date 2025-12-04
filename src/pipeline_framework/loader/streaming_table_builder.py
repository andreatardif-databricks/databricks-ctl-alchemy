"""
Streaming Table Builder - utilities for registering streaming tables
Platform-agnostic wrapper around streaming pipeline functions
"""

from config.pipeline_config import PipelineConfig
from pyspark import pipelines as dp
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
            name = f"{config.catalog}.{config.schema}.{config.table}"
        else:
            name = config.table

        table_properties = config.table_properties

        dp.create_streaming_table(name=name, table_properties=table_properties)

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
