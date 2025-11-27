"""
Main entry point for streaming pipeline framework
Loads YAML config and creates table configurations for pipeline execution
"""
import sys
import os
import inspect
from pyspark.sql import SparkSession

# Add current directory to path for absolute imports to work
# Try multiple methods since __file__ might not be available in some environments
try:
    current_dir = os.path.dirname(os.path.abspath(__file__))
except NameError:
    # Fallback: use inspect to find the current file
    current_dir = os.path.dirname(os.path.abspath(inspect.getfile(inspect.currentframe())))

sys.path.insert(0, current_dir)

import yaml
from pipeline_coordinator import StreamingPipelineCoordinator


def load_yaml_config(config_path: str) -> dict:
    """Load YAML configuration file"""
    with open(config_path, 'r') as f:
        return yaml.safe_load(f)


def create_table_configs(config: dict) -> list:
    """
    Create individual pipeline configurations for each table from YAML
    Each table gets its own pipeline execution context
    """
    pipeline_config = config.get('pipeline', {})
    tables = pipeline_config.get('tables', [])
    
    table_configs = []
    for table in tables:
        # Each table entry in YAML already has all needed config
        # Just add catalog/schema from pipeline level if they exist
        table_config = dict(table)  # Make a copy
        
        # Add pipeline-level catalog/schema if not already in table config
        if 'catalog' not in table_config and 'catalog' in pipeline_config:
            table_config['catalog'] = pipeline_config['catalog']
        if 'schema' not in table_config and 'schema' in pipeline_config:
            table_config['schema'] = pipeline_config['schema']
            
        table_configs.append(table_config)
    
    return table_configs


def main(config_path: str, spark: SparkSession = None):
    """Main entry point"""
    print(f"Loading config from {config_path}")
    config = load_yaml_config(config_path)
    
    print("Creating table configurations...")
    table_configs = create_table_configs(config)
    print(f"Found {len(table_configs)} tables to process")
    
    # Execute each table pipeline
    for idx, table_config in enumerate(table_configs):
        print(f"\n=== Processing table {idx + 1}/{len(table_configs)} ===")
        coordinator = StreamingPipelineCoordinator(config=table_config, spark=spark)
        coordinator.run()


if __name__ == "__main__":
    # spark is provided as a global variable in Databricks notebooks
    try:
        spark
    except NameError:
        from pyspark.sql import SparkSession
        spark = SparkSession.builder.getOrCreate()
    
    # Get config path from Spark config (set by DAB)
    config_path = spark.conf.get("config_path")
    print(f"Config path from config: {config_path}")
    
    if not config_path:
        raise RuntimeError(
            "Config path not provided. Set 'config_path' in Spark configuration"
        )
    
    print(f"Using config path: {config_path}")
    main(config_path, spark)
