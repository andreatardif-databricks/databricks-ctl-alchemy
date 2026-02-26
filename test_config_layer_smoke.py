#!/usr/bin/env python3
"""
Smoke test for config layer - single file to run on Databricks.
Run: python3 test_config_layer_smoke.py
"""

import sys
import tempfile
from pathlib import Path

# Add src to path
sys.path.insert(0, str(Path(__file__).parent / "src"))

from hermes.pipeline_framework.config import (
    ConfigLoader,
    ConfigMerger,
    SourcePathBuilder,
    TableNameResolver,
    PipelineConfig
)
from hermes.pipeline_framework.config.config_validator import validate_single_config
from hermes.pipeline_framework.spec import create_spec


def test_config_loader():
    """Test YAML loading with variable substitution."""
    print("✓ Testing ConfigLoader...")
    
    # Create temp YAML file
    with tempfile.NamedTemporaryFile(mode='w', suffix='.yaml', delete=False) as f:
        f.write("""
catalog: ${catalog_name}
schema: hermes_dev
tables:
  - name: users
    reader: json
""")
        temp_path = f.name
    
    loader = ConfigLoader()
    config = loader.load_and_substitute(temp_path, {"catalog_name": "test_catalog"})
    
    assert config["catalog"] == "test_catalog"
    assert config["schema"] == "hermes_dev"
    assert len(config["tables"]) == 1
    print(f"  ✓ Loaded config: {config['catalog']}.{config['schema']}")
    
    Path(temp_path).unlink()


def test_config_merger():
    """Test config merging with skip keys."""
    print("✓ Testing ConfigMerger...")
    
    defaults = {
        "catalog": "default_catalog",
        "reader": "json",
        "source_path": "default/path",  # Should be skipped
        "except_column_list": ["col1"]
    }
    
    table_config = {
        "name": "users",
        "source_path": "custom/path",  # Should override
        "except_column_list": ["col2"]
    }
    
    merger = ConfigMerger()
    merged = merger.merge_with_defaults(table_config, defaults)
    
    assert merged["catalog"] == "default_catalog"
    assert merged["source_path"] == "custom/path"  # Not inherited
    assert merged["except_column_list"] == ["col2"]  # Table wins
    print(f"  ✓ Merged config with {len(merged)} keys")


def test_source_path_builder():
    """Test path building for bronze/silver."""
    print("✓ Testing SourcePathBuilder...")
    
    builder = SourcePathBuilder()
    
    # Bronze path
    bronze_config = {"source_prefix": "s3://bucket"}
    bronze_path = builder.build_source_path(
        layer="bronze",
        table_name="john_users",  # Has prefix
        original_table_name="users",  # Original
        config=bronze_config
    )
    assert "users" in bronze_path  # Uses original
    print(f"  ✓ Bronze path: {bronze_path}")
    
    # Silver path
    silver_config = {"catalog": "main", "schema": "cleaned"}
    silver_path = builder.build_source_path(
        layer="silver",
        table_name="john_users",  # Prefixed
        original_table_name="users",
        config=silver_config
    )
    assert len(silver_path) > 0
    print(f"  ✓ Silver path: {silver_path}")


def test_table_name_resolver():
    """Test user prefix extraction and application."""
    print("✓ Testing TableNameResolver...")
    
    resolver = TableNameResolver()
    
    # Extract firstname from email
    firstname = resolver.extract_firstname("john.doe@example.com")
    assert firstname == "john"
    print(f"  ✓ Extracted firstname: {firstname}")
    
    # Apply prefix
    prefixed = resolver.apply_user_prefix("john", "transactions")
    assert len(prefixed) > len("transactions")  # Should be longer
    assert "john" in prefixed and "transactions" in prefixed
    print(f"  ✓ Prefixed table: {prefixed}")


def test_spec_factory():
    """Test reader spec creation."""
    print("✓ Testing SpecFactory...")
    
    # JSON spec
    json_config = {"json": {"options": {"multiline": "true"}}}
    json_spec = create_spec("json", json_config)
    assert json_spec is not None
    print(f"  ✓ Created JSON spec with options: {json_spec.options}")
    
    # Kafka spec
    kafka_config = {"kafka": {"topic": "events"}}
    kafka_spec = create_spec("kafka", kafka_config)
    assert kafka_spec is not None
    assert kafka_spec.topic == "events"
    print(f"  ✓ Created Kafka spec for topic: {kafka_spec.topic}")
    
    # Streaming table returns None
    streaming_spec = create_spec("streaming_table", {})
    assert streaming_spec is None
    print(f"  ✓ Streaming table spec is None (as expected)")


def test_pipeline_config():
    """Test full pipeline config loading."""
    print("✓ Testing PipelineConfig.from_unified_yaml()...")
    
    # Create temp unified config
    with tempfile.NamedTemporaryFile(mode='w', suffix='.yaml', delete=False) as f:
        f.write("""
catalog: ${catalog}
schema: ${schema}
layers:
  bronze:
    layer_defaults:
      reader: json
      source_prefix: s3://test-bucket
    tables:
      - table: users
        original_table_name: users
  silver:
    layer_defaults:
      reader: streaming_table
    tables:
      - table: users
        original_table_name: users
""")
        temp_path = f.name
    
    # Load bronze config
    config = PipelineConfig.from_unified_yaml(
        yaml_path=temp_path,
        layer="bronze",
        table_name="users",
        catalog="test_catalog",
        schema="test_schema",
        user_prefix=None
    )
    
    assert config.catalog == "test_catalog"
    assert config.schema == "test_schema"
    print(f"  ✓ Loaded PipelineConfig for {config.catalog}.{config.schema}.{config.table_name}")
    
    Path(temp_path).unlink()


def test_config_validator():
    """Test config validation."""
    print("✓ Testing config_validator...")
    
    # Create temp valid config
    with tempfile.NamedTemporaryFile(mode='w', suffix='.yaml', delete=False) as f:
        f.write("""
tables:
  - table: users
    reader: json
    identity: ["id"]
  - table: transactions
    reader: json
    identity: ["transaction_id"]
layers:
  bronze:
    layer_defaults:
      identity: ["id"]
    tables:
      - table: users
        reader: json
  silver:
    layer_defaults:
      identity: ["id"]
    tables:
      - table: users
""")
        temp_path = f.name
    
    is_error, is_warn, messages = validate_single_config(temp_path, "")
    
    assert not is_error, f"Expected no errors, got: {messages}"
    print(f"  ✓ Config validated (errors={is_error}, warnings={is_warn})")
    
    Path(temp_path).unlink()


def main():
    """Run all smoke tests."""
    print("\n" + "="*60)
    print("CONFIG LAYER SMOKE TEST - Databricks")
    print("="*60 + "\n")
    
    tests = [
        test_config_loader,
        test_config_merger,
        test_source_path_builder,
        test_table_name_resolver,
        test_spec_factory,
        test_pipeline_config,
        test_config_validator
    ]
    
    passed = 0
    failed = 0
    
    for test in tests:
        try:
            test()
            passed += 1
        except Exception as e:
            print(f"  ✗ FAILED: {e}")
            failed += 1
            import traceback
            traceback.print_exc()
    
    print("\n" + "="*60)
    print(f"RESULTS: {passed} passed, {failed} failed")
    print("="*60 + "\n")
    
    return 0 if failed == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
