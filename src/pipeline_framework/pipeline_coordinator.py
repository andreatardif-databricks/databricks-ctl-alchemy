"""
Streaming Pipeline Coordinator
Main coordinator that orchestrates the pipeline execution flow
"""

import logging

from config.pipeline_config import PipelineConfig
from loader.loader_factory import create_pipeline_loader
from pyspark.sql import SparkSession
from reader.reader_factory import create_reader
from transformer.transformer_factory import create_transformer_pipeline

logger = logging.getLogger(__name__)


class StreamingPipelineCoordinator:
    """
    Coordinates streaming pipeline execution by orchestrating config building,
    data reading, transformation, and loading phases
    """

    def __init__(self, config: PipelineConfig, spark: SparkSession = None):
        """
        Initialize the pipeline coordinator

        Args:
            config: Pipeline configuration (PipelineConfig object)
            spark: Optional SparkSession (will be created if not provided)
        """
        self.config = config
        self.spark = spark

    def run(self):
        """Execute the complete pipeline flow"""
        logger.info("Building pipeline configuration...")

        # Use the PipelineConfig directly
        pipeline_config = self.config

        logger.info("Initializing data reader...")
        reader = create_reader(pipeline_config)

        logger.info("Creating transformer pipeline...")
        transformer = create_transformer_pipeline(
            pipeline_config.transformers, pipeline_config
        )

        logger.info("Initializing pipeline loader...")
        loader = create_pipeline_loader(pipeline_config)

        quarantine_table = f"ctl_external_contractors_v4c_silver.alchemerdb.{pipeline_config.table}_quarantine"
        logger.info("Building and registering streaming tables...")
        loader.build_and_register(reader, transformer, quarantine_name=quarantine_table)

        logger.info("Pipeline execution complete!")
        return loader
