"""
Streaming Pipeline Coordinator
Main coordinator that orchestrates the pipeline execution flow
"""

import logging
from dataclasses import replace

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

        # Create history reader alongside the main reader — both are reader concerns
        hist_reader = None
        layer = pipeline_config.metadata.get("layer")
        if (
            layer != "silver"
            and pipeline_config.use_history
            and pipeline_config.hist_path
        ):
            hist_reader = create_reader(
                replace(
                    pipeline_config,
                    reader=pipeline_config.hist_reader,
                    source_path=pipeline_config.hist_path,
                )
            )
            logger.info(
                "Initializing history reader for table %s from path %s",
                pipeline_config.table,
                pipeline_config.hist_path,
            )

        logger.info("Creating transformer pipeline...")
        transformer = create_transformer_pipeline(
            pipeline_config.transformers, pipeline_config
        )

        logger.info("Initializing pipeline loader...")
        loader = create_pipeline_loader(pipeline_config)

        logger.info("Building and registering streaming tables...")
        loader.build_and_register(reader, transformer, hist_reader=hist_reader)

        logger.info("Pipeline execution complete!")
        return loader
