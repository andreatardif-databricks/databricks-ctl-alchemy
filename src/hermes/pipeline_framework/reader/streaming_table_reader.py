"""
StreamingTableReader - Reads from DLT streaming tables or Delta Change Data Feed.
"""

from typing import Any
from pyspark.sql.types import ArrayType, StructType, StructField, StringType
from pyspark.sql.functions import lit, array


class StreamingTableReader:
    """Reader for DLT streaming tables and Delta CDF."""
    
    def __init__(self, config: Any):
        """
        Initialize streaming table reader.
        
        Args:
            config: Configuration object with source_path and read_change_feed flag
        """
        self.source_path = config.source_path
        self.read_change_feed = getattr(config, "read_change_feed", False)
    
    def read(self, config: Any):
        """
        Read from streaming table or CDF.
        
        Args:
            config: Configuration object with spark session
        
        Returns:
            DataFrame with error_details column added
        """
        if self.read_change_feed:
            # Use Delta format with readChangeFeed option for CDF
            df = (config.spark.readStream
                  .format("delta")
                  .option("readChangeFeed", "true")
                  .load(self.source_path))
        else:
            # Standard DLT streaming table read
            df = config.spark.readStream.table(self.source_path)
        
        # Add error_details column (empty array by default)
        df = df.withColumn("error_details", lit(None).cast(self.get_error_details_schema()))
        
        return df
    
    def get_error_details_schema(self):
        """
        Get the schema for error_details column.
        
        Returns:
            ArrayType of StructType with error detail fields
        """
        error_struct = StructType([
            StructField("error_code", StringType(), nullable=True),
            StructField("transformer", StringType(), nullable=True),
            StructField("field", StringType(), nullable=True),
            StructField("error_message", StringType(), nullable=True),
            StructField("exception", StringType(), nullable=True),
            StructField("timestamp", StringType(), nullable=True),
        ])
        
        return ArrayType(error_struct, containsNull=True)
