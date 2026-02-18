"""
JSON CloudFiles reader for streaming JSON data from cloud storage
"""

import logging

from config.pipeline_config import PipelineConfig
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import current_timestamp, lit
from reader.base_reader import BaseReader

logger = logging.getLogger(__name__)


class JSONCloudFilesReader(BaseReader):
    """Reader for JSON files using Spark structured streaming with Auto Loader"""

    def __init__(self, config: PipelineConfig):
        """
        Initialize CloudFiles JSON reader

        Args:
            config: PipelineConfig object containing reader settings
        """
        self.config = config
        # Use source_path from top level (required for all jobs)
        self.source_path = config.source_path
        # Use options from JSON spec if available
        self.options = config.json_spec.options if config.json_spec else {}

    def read(self) -> DataFrame:
        """
        Read streaming JSON data from cloud files using Auto Loader

        Returns:
            Streaming DataFrame
        """
        spark = SparkSession.builder.getOrCreate()

        # Build the streaming reader for JSON
        reader = spark.readStream.format("cloudFiles").option(
            "cloudFiles.format", "json"
        )

        if self.config.table_schema:
            # Use explicit schema
            reader = reader.schema(self.config.table_schema)
        else:
            # Use schema inference and evolution
            reader = reader.option("cloudFiles.inferColumnTypes", "true").option(
                "cloudFiles.schemaEvolutionMode", "addNewColumns"
            )

        # Add any additional options
        for key, value in self.options.items():
            reader = reader.option(key, value)

        # Load the data
        df = reader.load(self.source_path)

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

        logger.info("CloudFiles JSON reader initialized for path: %s", self.source_path)
        return df
