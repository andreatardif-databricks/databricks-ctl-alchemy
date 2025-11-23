"""
Core framework orchestration
Coordinates interpreter, reader, transformer, and loader factories
"""
import json
from config.interpreter_factory import create_interpreter
from reader.reader_factory import create_reader
from transformer.transformer_factory import create_transformers
from loader.loader_factory import create_loader


class DLTFramework:
    """Main orchestrator for DLT pipeline execution"""
    
    def __init__(self, config: dict, spark):
        self.config = config
        self.spark = spark
        self.pipeline_config = config.get('pipeline', {})
        self.table_config = self.pipeline_config.get('table', {})
        
    def run(self):
        """Execute the pipeline for a single table"""
        table_name = self.table_config.get('table')
        print(f"Running pipeline for table: {table_name}")
        
        # Step 1: Interpret configuration
        print("Step 1: Interpreting configuration...")
        interpreter = create_interpreter(self.config)
        config = interpreter.interpret(self.config, self.spark)
        print(f"Interpreted config: ")
        # Create a copy of config dict without spark session for JSON serialization
        config_dict = {k: v for k, v in config.__dict__.items() if k != 'spark'}
        config_dict['spark'] = f"SparkSession available: {config.spark is not None}"
        print(json.dumps(config_dict, indent=2))
        
        # Step 2: Create reader
        print("Step 2: Creating reader...")
        reader = create_reader(config)
        
        # Step 3: Create transformers (if defined)
        transformer = None
        if config.transformers:
            print(f"Step 3: Creating transformer(s)...")
            transformer = create_transformers(config.transformers, config)
            if transformer:
                print(f"✓ Created transformer: {type(transformer).__name__}")
            else:
                print("⚠️  No valid transformers found")
        else:
            print("Step 3: No transformers configured")
        
        # Step 4: Load data (reader and transformer processing happens inside DLT)
        print("Step 4: Creating streaming table...")
        loader = create_loader(config)
        loader.load(reader, transformer)
        
        print(f"✓ Pipeline completed for table: {config.table}")

