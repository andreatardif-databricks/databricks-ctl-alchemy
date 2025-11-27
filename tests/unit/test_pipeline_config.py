"""
Test script to validate pipeline config creation logic
"""
import yaml
import sys
from pathlib import Path

# Add src to path
sys.path.insert(0, str(Path(__file__).parent / 'src' / 'pipeline_framework'))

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

def test_bronze_config():
    """Test bronze pipeline config parsing"""
    print("=" * 60)
    print("Testing bronze pipeline config parsing...")
    print("=" * 60)
    
    config_path = "src/pipeline_framework/pipelines/chimera/bronze.yml"
    config = load_yaml_config(config_path)
    
    print("\n1. Loaded YAML config:")
    print(yaml.dump(config, default_flow_style=False, indent=2))
    
    table_configs = create_table_configs(config)
    
    print(f"\n2. Created {len(table_configs)} table config(s):")
    for idx, table_config in enumerate(table_configs):
        print(f"\n   Table {idx + 1}:")
        print(f"   - table: {table_config.get('table', 'MISSING')}")
        print(f"   - reader: {table_config.get('reader', 'MISSING')}")
        print(f"   - loader: {table_config.get('loader', 'MISSING')}")
        print(f"   - source_path: {table_config.get('source_path', 'MISSING')}")
        print(f"   - catalog: {table_config.get('catalog', 'NOT SET')}")
        print(f"   - schema: {table_config.get('schema', 'NOT SET')}")
    
    print("\n3. Validation:")
    all_valid = True
    for idx, table_config in enumerate(table_configs):
        issues = []
        if not table_config.get('table'):
            issues.append("Missing 'table' field")
        if not table_config.get('reader'):
            issues.append("Missing 'reader' field")
        if not table_config.get('loader'):
            issues.append("Missing 'loader' field")
        if table_config.get('reader') == 'json' and not table_config.get('source_path'):
            issues.append("JSON reader requires 'source_path'")
        
        if issues:
            print(f"   ❌ Table {idx + 1} ({table_config.get('table', 'unknown')}): {', '.join(issues)}")
            all_valid = False
        else:
            print(f"   ✅ Table {idx + 1} ({table_config.get('table')}): Valid")
    
    print("\n" + "=" * 60)
    if all_valid:
        print("✅ All table configurations are valid!")
    else:
        print("❌ Some configurations have issues")
    print("=" * 60)
    
    return all_valid

if __name__ == "__main__":
    success = test_bronze_config()
    sys.exit(0 if success else 1)
