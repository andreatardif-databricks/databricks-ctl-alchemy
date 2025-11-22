"""
Loader utilities for DLT - class-based wrapper around dlt module functions
"""
import dlt
from pyspark.sql import DataFrame
from reader.base_reader import BaseReader
from transformer.base_transformer import BaseTransformer


class DLTLoader:
    """Class-based DLT loader utilities"""
    
    @classmethod
    def create_streaming_table(cls, config):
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
    def create_append(cls, config, reader: BaseReader, transformer: BaseTransformer = None):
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
    def create_auto_cdc_flow(cls, target: str, source: str, keys: list, sequence_by: str = None, **kwargs):
        """
        Create a CDC flow using DLT's apply_changes
        
        Args:
            target: Target table name
            source: Source table name or DataFrame
            keys: List of primary key column names
            sequence_by: Column to use for ordering changes (e.g., timestamp)
            **kwargs: Additional arguments to pass to dlt.apply_changes
        
        Returns:
            DLT apply_changes result
        """
        return dlt.apply_changes(
            target=target,
            source=source,
            keys=keys,
            sequence_by=sequence_by,
            **kwargs
        )

