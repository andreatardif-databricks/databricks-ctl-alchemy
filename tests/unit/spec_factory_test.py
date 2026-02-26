"""
Unit tests for SpecFactory.
"""

import pytest
from hermes.pipeline_framework.spec.spec_factory import create_spec
from hermes.pipeline_framework.spec.specs import JSONSpec, KafkaSpec


class TestSpecFactory:
    """Test suite for create_spec factory function."""
    
    def test_create_spec_json_returns_json_spec(self):
        """Type: Unit - Verify JSON reader creates JSONSpec."""
        spec = create_spec("json", {"json": {"options": {"multiLine": True}}})
        
        assert isinstance(spec, JSONSpec)
        assert spec.options == {"multiLine": True}
    
    def test_create_spec_kafka_returns_kafka_spec(self):
        """Type: Unit - Verify Kafka reader creates KafkaSpec."""
        spec = create_spec("kafka", {
            "kafka": {
                "topic": "my-topic",
                "bootstrap_servers": ["broker:9092"]
            }
        })
        
        assert isinstance(spec, KafkaSpec)
        assert spec.topic == "my-topic"
        assert spec.bootstrap_servers == ["broker:9092"]
    
    def test_create_spec_streaming_table_returns_none(self):
        """Type: Unit - Verify streaming_table reader returns None."""
        result = create_spec("streaming_table", {})
        
        assert result is None
    
    def test_create_spec_unknown_reader_returns_none(self):
        """Type: Unit - Verify unknown reader returns None."""
        assert create_spec("snowflake", {}) is None
        assert create_spec("completely_unknown", {}) is None
    
    def test_create_spec_kafka_missing_topic_raises_value_error(self):
        """Type: Negative - Verify ValueError when Kafka topic is missing."""
        with pytest.raises(ValueError, match="topic"):
            create_spec("kafka", {"kafka": {"bootstrap_servers": ["broker:9092"]}})
    
    def test_create_spec_json_with_empty_config_returns_empty_options(self):
        """Type: Edge - Verify JSON spec with no config returns empty options."""
        spec = create_spec("json", {})
        
        assert isinstance(spec, JSONSpec)
        assert spec.options == {}
    
    def test_create_spec_case_insensitive_json(self):
        """Type: Unit - Verify case-insensitive matching for JSON."""
        spec = create_spec("JSON", {"json": {"options": {}}})
        
        assert isinstance(spec, JSONSpec)
    
    def test_create_spec_case_insensitive_kafka(self):
        """Type: Unit - Verify case-insensitive matching for Kafka."""
        spec = create_spec("KAFKA", {"kafka": {"topic": "test"}})
        
        assert isinstance(spec, KafkaSpec)
    
    def test_create_spec_json_options_with_multiple_keys(self):
        """Type: Unit - Verify multiple JSON options are preserved."""
        spec = create_spec("json", {
            "json": {
                "options": {
                    "multiLine": True,
                    "mode": "PERMISSIVE",
                    "columnNameOfCorruptRecord": "_corrupt_record"
                }
            }
        })
        
        assert spec.options["multiLine"] is True
        assert spec.options["mode"] == "PERMISSIVE"
        assert spec.options["columnNameOfCorruptRecord"] == "_corrupt_record"
    
    def test_create_spec_kafka_with_security_config(self):
        """Type: Unit - Verify Kafka security configuration is captured."""
        spec = create_spec("kafka", {
            "kafka": {
                "topic": "secure-topic",
                "bootstrap_servers": ["broker:9092"],
                "security_protocol": "SASL_SSL",
                "sasl_mechanism": "SCRAM-SHA-512",
                "sasl_username": "user",
                "sasl_password": "pass"
            }
        })
        
        assert spec.security_protocol == "SASL_SSL"
        assert spec.sasl_mechanism == "SCRAM-SHA-512"
        assert spec.sasl_username == "user"
        assert spec.sasl_password == "pass"
