"""
Data readers for the pipeline framework.

Two implementations:
- JSONCloudFilesReader: Reads JSON from S3 via Spark Auto Loader
- StreamingTableReader: Reads from DLT streaming tables (bronze -> silver)
"""

import logging
from abc import ABC, abstractmethod

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import current_timestamp, lit

logger = logging.getLogger(__name__)


class BaseReader(ABC):
    """Abstract base class for data readers"""

    @abstractmethod
    def read(self) -> DataFrame:
        pass


class JSONCloudFilesReader(BaseReader):
    """Reader for JSON files using Spark structured streaming with Auto Loader"""

    def __init__(self, config):
        self.config = config
        self.source_path = config.source_path
        self.options = config.json_spec.options if config.json_spec else {}

    def read(self) -> DataFrame:
        spark = SparkSession.builder.getOrCreate()

        reader = spark.readStream.format("cloudFiles").option(
            "cloudFiles.format", "json"
        )

        if self.config.table_schema:
            reader = reader.schema(self.config.table_schema)
        else:
            reader = reader.option("cloudFiles.inferColumnTypes", "true").option(
                "cloudFiles.schemaEvolutionMode", "addNewColumns"
            )

        for key, value in self.options.items():
            if key != "cloudFiles.rescuedDataColumn":
                reader = reader.option(key, value)

        # CRITICAL: Enable rescued data column to prevent silent data loss
        reader = reader.option("cloudFiles.rescuedDataColumn", "_rescued_data")

        df = reader.load(self.source_path)
        df = df.withColumn("last_modified_time", current_timestamp())

        logger.info("CloudFiles JSON reader initialized for path: %s", self.source_path)
        return df


class StreamingTableReader(BaseReader):
    """Reader for DLT streaming tables using streaming reads"""

    def __init__(self, config):
        self.config = config
        self.source_path = config.source_path

    def read(self) -> DataFrame:
        read_change_feed = getattr(self.config, "read_change_feed", False)

        if read_change_feed:
            df = (
                self.config.spark.readStream.format("delta")
                .option("readChangeFeed", "true")
                .table(self.source_path)
            )
        else:
            df = self.config.spark.readStream.table(self.source_path)

        df = df.withColumn(
            "error_details",
            lit(None).cast(
                "array<struct<error_code:string, transformer:string, field:string, error_message:string, exception:string, timestamp:string>>"
            ),
        )
        df = df.withColumn("recovery_status", lit(None).cast("string"))
        df = df.withColumn("last_modified_time", current_timestamp())

        return df


def create_reader(config) -> BaseReader:
    """Create a reader based on config.reader type."""
    reader_type = config.reader.lower()
    if reader_type == "json":
        return JSONCloudFilesReader(config)
    if reader_type == "streaming_table":
        return StreamingTableReader(config)
    raise ValueError(f"Reader type '{reader_type}' not found")
