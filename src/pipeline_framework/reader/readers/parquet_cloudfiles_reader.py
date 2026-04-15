"""
Parquet CloudFiles reader for streaming Parquet data from cloud storage
"""

import logging

from config.pipeline_config import PipelineConfig
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import current_timestamp
from reader.base_reader import BaseReader

logger = logging.getLogger(__name__)


class ParquetCloudFilesReader(BaseReader):
    """Reader for Parquet files using Spark structured streaming with Auto Loader"""

    def __init__(self, config: PipelineConfig):
        """
        Initialize CloudFiles Parquet reader

        Args:
            config: PipelineConfig object containing reader settings
        """
        self.config = config
        self.source_path = config.source_path
        self.options = config.parquet_spec.options if config.parquet_spec else {}

    def read(self) -> DataFrame:
        """
        Read streaming Parquet data from cloud files using Auto Loader

        Returns:
            Streaming DataFrame
        """
        spark = SparkSession.builder.getOrCreate()

        reader = spark.readStream.format("cloudFiles").option(
            "cloudFiles.format", "parquet"
        )

        if self.config.table_schema:
            reader = reader.schema(self.config.table_schema)
        else:
            reader = reader.option("cloudFiles.inferColumnTypes", "true").option(
                "cloudFiles.schemaEvolutionMode", "addNewColumns"
            )

        for key, value in self.options.items():
            reader = reader.option(key, value)

        df = reader.load(self.source_path)

        df = df.withColumn("last_modified_time", current_timestamp())

        logger.info(
            "CloudFiles Parquet reader initialized for path: %s", self.source_path
        )
        return df
