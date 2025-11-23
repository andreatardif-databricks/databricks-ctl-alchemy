"""
Loader utilities for DLT - class-based wrapper around dlt module functions
"""
import dlt
from pyspark.sql import DataFrame, SparkSession
from reader.base_reader import BaseReader
from transformer.base_transformer import BaseTransformer
from config.pipeline_config import PipelineConfig


class DLTLoader:
    """Class-based DLT loader utilities"""
    
    @classmethod
    def create_streaming_table(cls, config: PipelineConfig):
        """
        Create a streaming table using DLT
        
        Args:
            config: PipelineConfig object containing table settings
        """
        # Construct full table name if catalog/schema are provided
        if config.catalog and config.schema:
            name = f"{config.catalog}.{config.schema}.{config.table}"
        else:
            name = config.table
            
        table_properties = config.table_properties
        
        dlt.create_streaming_table(
            name=name,
            table_properties=table_properties
        )
    
    @classmethod
    def create_append(cls, config: PipelineConfig, reader: BaseReader, transformer: BaseTransformer = None):
        """
        Create an append flow using DLT
        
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
        
        @dlt.append_flow(
            name=f"{target_table}_append_flow".replace(".", "_"),
            target=target_table
        )
        def append_flow():
            # Read data
            df = reader.read()
            
            # Apply transformation if provided
            if transformer:
                df = transformer.transform()(df)
            
            return df
    
    @classmethod
    def create_auto_cdc_flow(cls, target: str, source: str, keys: list, sequence_by: list = None, **kwargs):
        """
        Create a CDC flow using DLT's apply_changes
        
        Args:
            target: Target table name
            source: Source table name or DataFrame
            keys: List of primary key column names
            sequence_by: List of column names to use for ordering changes (e.g., timestamps)
            **kwargs: Additional arguments to pass to dlt.apply_changes
        
        Returns:
            DLT apply_changes result
        """
        dlt.apply_changes(
            flow_name=f"{target.replace('.', '_')}_cdc_flow",
            target=target,
            source=source,
            keys=keys,
            sequence_by=sequence_by,
            # **kwargs
        )
    
    @classmethod
    def create_view(cls, config: PipelineConfig, reader: BaseReader, transformer: BaseTransformer = None, view_name: str = None):
        """
        Create a DLT view for querying data without storing it
        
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
        
        # Construct full view name if catalog/schema are provided
        if config.catalog and config.schema:
            full_view_name = f"{config.catalog}.{config.schema}.{view_name}"
        else:
            full_view_name = view_name
        
        @dlt.view(
            name=full_view_name.replace(".", "_"),
        )
        def view():
            # Read data
            df = reader.read()
            
            # Apply transformation if provided
            if transformer:
                df = transformer.transform()(df)
            
            return df

