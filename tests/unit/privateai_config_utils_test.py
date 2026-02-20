"""
Test suite for PrivateAIConfigUtils class.
Tests cover payload template generation and entity checking.
"""
# ruff: noqa: S101, E402

import os
import sys

# Add paths for imports
utils_path = os.path.join(os.path.dirname(__file__), "..", "..", "src")
sys.path.insert(0, utils_path)

import pytest

from utils.scrubber.privatai_config_utils import PrivateAIConfigUtils


@pytest.fixture
def full_config():
    """Full Private AI configuration."""
    return {
        "entity_detection": {
            "entity_types": [
                {"type": "ENABLE", "value": ["PHONE_NUMBER", "AGE", "EMAIL"]}
            ],
            "accuracy": "high",
        },
        "link_batch": True,
        "custom_field": "custom_value",
    }


class TestPrivateAIConfigUtils:
    """Test cases for PrivateAIConfigUtils class."""

    def test_get_payload_template_merges_config(self, full_config):
        """Test payload template merges provided config with defaults."""
        result = PrivateAIConfigUtils.get_payload_template(config=full_config)

        # Should have default fields
        assert "text" in result
        assert isinstance(result["text"], list)

        # Should have merged fields from config
        assert result["link_batch"] is True
        assert result["entity_detection"]["accuracy"] == "high"
        assert result["custom_field"] == "custom_value"

    def test_payload_template_preserves_entity_types(self, full_config):
        """Test payload template preserves entity_types configuration."""
        result = PrivateAIConfigUtils.get_payload_template(config=full_config)

        entity_types = result["entity_detection"]["entity_types"]
        assert len(entity_types) == 1
        assert entity_types[0]["type"] == "ENABLE"
        assert "PHONE_NUMBER" in entity_types[0]["value"]
        assert "AGE" in entity_types[0]["value"]
        assert "EMAIL" in entity_types[0]["value"]
