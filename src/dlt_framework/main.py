"""
Main entry point for DLT framework
Loads YAML config and splits tables for pipeline execution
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
from framework import DLTFramework


def load_yaml_config(config_path: str) -> dict:
    """Load YAML configuration file"""
    with open(config_path, 'r') as f:
        return yaml.safe_load(f)


def split_tables(config: dict) -> list:
    """
    Split tables from a single YAML into separate pipeline configurations
    Each table gets its own pipeline execution context
    """
    pipeline_config = config.get('pipeline', {})
    tables = pipeline_config.get('tables', [])
    
    table_configs = []
    for table in tables:
        # Create a copy of pipeline config for each table
        table_pipeline = {
            'pipeline': {
                'catalog': pipeline_config.get('catalog'),
                'schema': pipeline_config.get('schema'),
                'table': table
            }
        }
        table_configs.append(table_pipeline)
    
    return table_configs


def main(config_path: str, spark: SparkSession = None):
    """Main entry point"""
    print(f"Loading config from {config_path}")
    config = load_yaml_config(config_path)
    
    print("Splitting tables...")
    table_configs = split_tables(config)
    print(f"Found {len(table_configs)} tables to process")
    
    # Execute each table pipeline
    for idx, table_config in enumerate(table_configs):
        print(f"\n=== Processing table {idx + 1}/{len(table_configs)} ===")
        framework = DLTFramework(table_config, spark)
        framework.run()


if __name__ == "__main__":
    
    # Get config path from Spark config (set by DAB)
    config_path = spark.conf.get("config_path")
    print(f"Config path from config: {config_path}")
    
    if not config_path:
        raise RuntimeError(
            "Config path not provided. Set 'config_path' in Spark configuration"
        )
    
    print(f"Using config path: {config_path}")
    main(config_path, spark)
