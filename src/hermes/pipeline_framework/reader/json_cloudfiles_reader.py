"""
JSONCloudFilesReader - Reads JSON data from cloud storage using Auto Loader.
"""

from typing import Any


class JSONCloudFilesReader:
    """Reader for JSON CloudFiles using Databricks Auto Loader."""
    
    def __init__(self, config: Any):
        """
        Initialize JSON CloudFiles reader.
        
        Args:
            config: Configuration object with source_path, json_spec, table_schema
        """
        self.source_path = config.source_path
        self.table_schema = getattr(config, "table_schema", None)
        
        # Extract options from json_spec if present
        if hasattr(config, "json_spec") and config.json_spec:
            self.options = config.json_spec.options
        else:
            self.options = {}
    
    def read(self, config: Any):
        """
        Read JSON data using cloudFiles format.
        
        Args:
            config: Configuration object with spark session
        
        Returns:
            DataFrame from cloudFiles read
        """
        stream = config.spark.readStream.format("cloudFiles")
        stream = stream.option("cloudFiles.format", "json")
        
        # Apply inference options if no schema
        if self.table_schema is None:
            stream = stream.option("cloudFiles.inferColumnTypes", "true")
            stream = stream.option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        
        # Apply custom options
        for key, value in self.options.items():
            stream = stream.option(key, value)
        
        return stream.load(self.source_path)
