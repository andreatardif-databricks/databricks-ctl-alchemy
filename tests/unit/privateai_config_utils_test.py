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


@pytest.fixture
def minimal_config():
    """Minimal configuration with only entity_detection."""
    return {
        "entity_detection": {
            "entity_types": [{"type": "ENABLE", "value": ["PHONE_NUMBER"]}]
        }
    }


class TestPrivateAIConfigUtils:
    """Test cases for PrivateAIConfigUtils class."""

    def test_get_payload_template_with_none_config(self):
        """Test payload template with None config returns defaults."""
        result = PrivateAIConfigUtils.get_payload_template(config=None)

        assert result == {
            "text": [],
            "link_batch": False,
        }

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

    def test_get_payload_template_config_overrides_defaults(self):
        """Test provided config overrides default values."""
        config = {"link_batch": True}

        result = PrivateAIConfigUtils.get_payload_template(config=config)

        assert result["link_batch"] is True  # Overridden from False

    def test_is_entity_enabled_returns_true_for_enabled(self, minimal_config):
        """Test is_entity_enabled returns True for enabled entity."""
        result = PrivateAIConfigUtils.is_entity_enabled(minimal_config, "PHONE_NUMBER")

        assert result is True

    def test_is_entity_enabled_returns_false_for_disabled(self, minimal_config):
        """Test is_entity_enabled returns False for non-enabled entity."""
        result = PrivateAIConfigUtils.is_entity_enabled(minimal_config, "EMAIL")

        assert result is False

    def test_is_entity_enabled_with_multiple_entities(self, full_config):
        """Test is_entity_enabled with multiple enabled entities."""
        assert (
            PrivateAIConfigUtils.is_entity_enabled(full_config, "PHONE_NUMBER") is True
        )
        assert PrivateAIConfigUtils.is_entity_enabled(full_config, "AGE") is True
        assert PrivateAIConfigUtils.is_entity_enabled(full_config, "EMAIL") is True
        assert PrivateAIConfigUtils.is_entity_enabled(full_config, "SSN") is False

    def test_is_entity_enabled_missing_entity_detection(self):
        """Test is_entity_enabled returns False when entity_detection missing."""
        config = {"some_field": "value"}

        result = PrivateAIConfigUtils.is_entity_enabled(config, "PHONE_NUMBER")

        assert result is False

    def test_is_entity_enabled_missing_entity_types(self):
        """Test is_entity_enabled returns False when entity_types missing."""
        config = {"entity_detection": {}}

        result = PrivateAIConfigUtils.is_entity_enabled(config, "PHONE_NUMBER")

        assert result is False

    def test_payload_template_preserves_entity_types(self, full_config):
        """Test payload template preserves entity_types configuration."""
        result = PrivateAIConfigUtils.get_payload_template(config=full_config)

        entity_types = result["entity_detection"]["entity_types"]
        assert len(entity_types) == 1
        assert entity_types[0]["type"] == "ENABLE"
        assert "PHONE_NUMBER" in entity_types[0]["value"]
        assert "AGE" in entity_types[0]["value"]
        assert "EMAIL" in entity_types[0]["value"]
