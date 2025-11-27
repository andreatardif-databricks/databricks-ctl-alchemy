"""
Test script to validate the config refactoring
Tests both old and new config paths
"""
import sys
import os
sys.path.insert(0, os.path.dirname(__file__))

from config.pipeline_config import PipelineConfig
from config.spec_factory import create_spec
from config.specs.json_spec import JSONSpec
from config.specs.kafka_spec import KafkaSpec


def test_json_spec_creation():
    """Test JSONSpec.from_config()"""
    print("\n=== Testing JSONSpec.from_config() ===")
    
    otherproperties = {
        'json': {
            'options': {
                'cloudFiles.format': 'json',
                'cloudFiles.schemaLocation': '/tmp/schemas'
            }
        }
    }
    
    json_spec = JSONSpec.from_config(otherproperties)
    print(f"Created JSONSpec: {json_spec}")
    assert json_spec.options['cloudFiles.format'] == 'json'
    print("✅ JSONSpec creation works!")


def test_kafka_spec_creation():
    """Test KafkaSpec.from_config()"""
    print("\n=== Testing KafkaSpec.from_config() ===")
    
    otherproperties = {
        'kafka': {
            'topic': 'test-topic',
            'bootstrap_servers': ['kafka:9092'],
            'group_id': 'test-group'
        }
    }
    
    kafka_spec = KafkaSpec.from_config(otherproperties)
    print(f"Created KafkaSpec: topic={kafka_spec.topic}, bootstrap={kafka_spec.bootstrap_servers}")
    assert kafka_spec.topic == 'test-topic'
    print("✅ KafkaSpec creation works!")


def test_spec_factory():
    """Test spec_factory routing"""
    print("\n=== Testing spec_factory.create_spec() ===")
    
    # Test JSON routing
    json_props = {'json': {'options': {}}}
    json_spec = create_spec('json', json_props)
    assert isinstance(json_spec, JSONSpec)
    print("✅ Factory routes 'json' → JSONSpec")
    
    # Test Kafka routing
    kafka_props = {'kafka': {'topic': 'test'}}
    kafka_spec = create_spec('kafka', kafka_props)
    assert isinstance(kafka_spec, KafkaSpec)
    print("✅ Factory routes 'kafka' → KafkaSpec")
    
    # Test streaming_table (no spec)
    streaming_spec = create_spec('streaming_table', {})
    assert streaming_spec is None
    print("✅ Factory returns None for 'streaming_table'")


def test_from_dict_compatibility():
    """Test backward compatibility of from_dict()"""
    print("\n=== Testing PipelineConfig.from_dict() backward compatibility ===")
    
    config = {
        'table': 'test_table',
        'reader': 'json',
        'source_path': 's3://bucket/path',
        'loader': 'append',
        'otherproperties': {
            'json': {
                'options': {
                    'cloudFiles.format': 'json'
                }
            }
        }
    }
    
    pipeline_config = PipelineConfig.from_dict(config, catalog='dev', schema='bronze')
    print(f"Created PipelineConfig: table={pipeline_config.table}, reader={pipeline_config.reader}")
    assert pipeline_config.table == 'test_table'
    assert pipeline_config.json_spec is not None
    assert pipeline_config.json_spec.options['cloudFiles.format'] == 'json'
    print("✅ from_dict() backward compatibility works!")


def test_from_yaml():
    """Test new from_yaml() method"""
    print("\n=== Testing PipelineConfig.from_yaml() ===")
    
    # Create a temporary YAML file
    import tempfile
    
    yaml_content = """
table: test_table
reader: json
source_path: s3://bucket/path
loader: append
otherproperties:
  json:
    options:
      cloudFiles.format: json
      cloudFiles.schemaLocation: /tmp/test
"""
    
    with tempfile.NamedTemporaryFile(mode='w', suffix='.yml', delete=False) as f:
        f.write(yaml_content)
        temp_path = f.name
    
    try:
        pipeline_config = PipelineConfig.from_yaml(temp_path, catalog='dev', schema='bronze')
        print(f"Created PipelineConfig: table={pipeline_config.table}, reader={pipeline_config.reader}")
        assert pipeline_config.table == 'test_table'
        assert pipeline_config.json_spec is not None
        assert pipeline_config.json_spec.options['cloudFiles.format'] == 'json'
        print("✅ from_yaml() works!")
    finally:
        os.unlink(temp_path)


def run_all_tests():
    """Run all tests"""
    print("=" * 60)
    print("TESTING CONFIG REFACTORING")
    print("=" * 60)
    
    try:
        test_json_spec_creation()
        test_kafka_spec_creation()
        test_spec_factory()
        test_from_dict_compatibility()
        test_from_yaml()
        
        print("\n" + "=" * 60)
        print("✅ ALL TESTS PASSED!")
        print("=" * 60)
        return True
    except Exception as e:
        print("\n" + "=" * 60)
        print(f"❌ TEST FAILED: {e}")
        print("=" * 60)
        import traceback
        traceback.print_exc()
        return False


if __name__ == '__main__':
    success = run_all_tests()
    sys.exit(0 if success else 1)
