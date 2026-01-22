"""
Streaming Table Builder - utilities for registering streaming tables
Platform-agnostic wrapper around streaming pipeline functions
"""

from config.pipeline_config import PipelineConfig
from pyspark import pipelines as dp
from pyspark.sql.functions import col, expr, struct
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
        apply_as_deletes: str = None,
        apply_as_truncates: str = None,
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
            apply_as_deletes: Expression for identifying delete operations (e.g., "operation = 'DELETE'")
            apply_as_truncates: Expression for identifying truncate operations (optional)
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

        # Add optional parameters if provided
        if apply_as_deletes:
            cdc_params["apply_as_deletes"] = expr(apply_as_deletes)

        if apply_as_truncates:
            cdc_params["apply_as_truncates"] = expr(apply_as_truncates)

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
