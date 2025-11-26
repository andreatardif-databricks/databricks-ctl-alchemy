"""
Streaming Pipeline Coordinator
Main coordinator that orchestrates the pipeline execution flow
"""
from config.interpreter_factory import create_config_builder
from reader.reader_factory import create_reader
from transformer.transformer_factory import create_transformer_pipeline
from loader.loader_factory import create_pipeline_loader
from pyspark.sql import SparkSession


class StreamingPipelineCoordinator:
    """
    Coordinates streaming pipeline execution by orchestrating config building, 
    data reading, transformation, and loading phases
    """
    
    def __init__(self, config: dict, spark: SparkSession = None):
        """
        Initialize the pipeline coordinator
        
        Args:
            config: Pipeline configuration dictionary
            spark: Optional SparkSession (will be created if not provided)
        """
        self.config = config
        self.spark = spark
        
    def run(self):
        """Execute the complete pipeline flow"""
        print("Building pipeline configuration...")
        config_builder = create_config_builder(self.config)
        pipeline_config = config_builder.build_config(self.config, self.spark)
        
        print("Initializing data reader...")
        reader = create_reader(pipeline_config)
        
        print("Creating transformer pipeline...")
        transformer = create_transformer_pipeline(pipeline_config.transformers, pipeline_config)
        
        print("Initializing pipeline loader...")
        loader = create_pipeline_loader(pipeline_config)
        
        print("Building and registering streaming tables...")
        loader.build_and_register(reader, transformer)
        
        print("Pipeline execution complete!")
        return loader
