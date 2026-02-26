"""
Parquet CloudFiles reader for streaming Parquet data from cloud storage
"""

import logging

from config.pipeline_config import PipelineConfig
from pyspark.sql import DataFrame, SparkSession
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
        # Use options from Parquet spec if available
        self.options = config.parquet_spec.options if config.parquet_spec else {}

    def read(self) -> DataFrame:
        """
        Read streaming Parquet data from cloud files using Auto Loader

        Returns:
            Streaming DataFrame
        """
        spark = SparkSession.builder.getOrCreate()

        # Build the streaming reader for Parquet
        reader = spark.readStream.format("cloudFiles").option(
            "cloudFiles.format", "parquet"
        )

        if self.config.table_schema:
            reader = reader.schema(self.config.table_schema)
        else:
            # parquet schema is usually embedded, but enable evolution if desired
            reader = reader.option("cloudFiles.schemaEvolutionMode", "addNewColumns")

        # Add any additional options (but filter out rescuedDataColumn to prevent override)
        for key, value in self.options.items():
            if key != "cloudFiles.rescuedDataColumn":
                reader = reader.option(key, value)

        # CRITICAL: enable rescued data column
        reader = reader.option("cloudFiles.rescuedDataColumn", "_rescued_data")

        df = reader.load(self.source_path)

        logger.info(
            "CloudFiles Parquet reader initialized for path: %s", self.source_path
        )
        return df
