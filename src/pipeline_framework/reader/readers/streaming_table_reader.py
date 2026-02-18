"""
Streaming table reader for reading from DLT streaming tables
Reads from bronze layer streaming tables in streaming mode
"""

from config.pipeline_config import PipelineConfig
from pyspark.sql import DataFrame
from pyspark.sql.functions import current_timestamp, lit
from reader.base_reader import BaseReader


class StreamingTableReader(BaseReader):
    """Reader for DLT streaming tables using streaming reads"""

    def __init__(self, config: PipelineConfig):
        """
        Initialize streaming table reader

        Args:
            config: PipelineConfig object containing reader settings
        """
        self.config = config
        # Use source_path which should contain the table name (catalog.schema.table)
        self.source_path = config.source_path

    def read(self) -> DataFrame:
        """
        Read data from streaming table using streaming read

        Returns:
            Streaming DataFrame: The streaming data from the table
        """

        # Read from streaming table using streaming read
        df = self.config.spark.readStream.option("readChangeFeed", "true").table(
            self.source_path
        )

        # Add error_details column

        df = df.withColumn(
            "error_details",
            lit(None).cast(
                "array<struct<error_code:string, transformer:string, field:string, error_message:string, exception:string, timestamp:string>>"
            ),
        )
        df = df.withColumn("recovery_status", lit(None).cast("string")).withColumn(
            "reprocessed_flag", lit(False).cast("boolean")
        )

        df = df.withColumn("last_modified_time", current_timestamp())
        return df
