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

    def __init__(
        self,
        config: dict | PipelineConfig | None = None,
        yaml_path: str | None = None,
        catalog: str = "",
        schema: str = "",
        spark: SparkSession = None,
    ):
        """
        Initialize the pipeline coordinator

        Args:
            config: Pipeline configuration (dict or PipelineConfig object, deprecated for dict)
            yaml_path: Path to YAML configuration file
            catalog: Optional catalog name override
            schema: Optional schema name override
            spark: Optional SparkSession (will be created if not provided)

        Note: Provide either config OR yaml_path, not both.
        """
        if config is not None and yaml_path is not None:
            raise ValueError("Provide either config or yaml_path, not both")
        if config is None and yaml_path is None:
            raise ValueError("Must provide either config or yaml_path")

        self.config = config  # Can be dict, PipelineConfig, or None
        self.yaml_path = yaml_path
        self.catalog = catalog
        self.schema = schema
        self.spark = spark

    def run(self):
        """Execute the complete pipeline flow"""
        logger.info("Building pipeline configuration...")

        if self.yaml_path:
            # Path 1: Load from YAML file
            pipeline_config = PipelineConfig.from_yaml(
                self.yaml_path,
                catalog=self.catalog,
                schema=self.schema,
                spark=self.spark,
            )
        elif isinstance(self.config, PipelineConfig):
            # Path 2: Already a PipelineConfig object (new simplified path)
            pipeline_config = self.config
        else:
            # Path 3: Backward compatibility - dict-based config
            pipeline_config = PipelineConfig.from_dict(
                self.config, catalog=self.catalog, schema=self.schema, spark=self.spark
            )

        logger.info("Initializing data reader...")
        reader = create_reader(pipeline_config)

        logger.info("Creating transformer pipeline...")
        transformer = create_transformer_pipeline(
            pipeline_config.transformers, pipeline_config
        )

        logger.info("Initializing pipeline loader...")
        loader = create_pipeline_loader(pipeline_config)

        logger.info("Building and registering streaming tables...")
        loader.build_and_register(reader, transformer)

        logger.info("Pipeline execution complete!")
        return loader
