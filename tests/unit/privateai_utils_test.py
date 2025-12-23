"""
Test suite for Private AI utility classes including replacement strategies and factory.
Tests cover strategy pattern implementation and configuration-based strategy creation.
"""

# ruff: noqa: S101, E402

import os
import sys

# Add paths for imports
utils_path = os.path.join(os.path.dirname(__file__), "..", "..", "src")
sys.path.insert(0, utils_path)

import pytest

from utils.scrubber.privateai_utils import (
    AgeReplaceStrategy,
    NoOpReplaceStrategy,
    PhoneNumberReplaceStrategy,
    PrivateAIResponseReplaceStrategyFactory,
)


@pytest.fixture
def phone_age_config():
    """Configuration with phone and age entities enabled."""
    return {
        "entity_detection": {
            "entity_types": [{"type": "ENABLE", "value": ["PHONE_NUMBER", "AGE"]}]
        }
    }


@pytest.fixture
def phone_only_config():
    """Configuration with only phone entity enabled."""
    return {
        "entity_detection": {
            "entity_types": [{"type": "ENABLE", "value": ["PHONE_NUMBER"]}]
        }
    }


@pytest.fixture
def empty_config():
    """Empty configuration."""
    return {}


class TestPhoneNumberReplaceStrategy:
    """Test cases for PhoneNumberReplaceStrategy."""

    def test_phone_number_replacement(self):
        """Test phone numbers are replaced with [PHONE_NUMBER]."""
        strategy = PhoneNumberReplaceStrategy(phone_number_region="US")

        response = {
            "processed_text": "Call me at 555-1234",
            "entities": [
                {
                    "best_label": "PHONE_NUMBER",
                    "text": "555-1234",
                    "start": 11,
                    "end": 19,
                }
            ],
        }

        result = strategy.run(privateai_reponse=response)

        assert result["processed_text"] == "Call me at [PHONE_NUMBER]"

    def test_no_entities_returns_unchanged(self):
        """Test response without entities is returned unchanged."""
        strategy = PhoneNumberReplaceStrategy(phone_number_region="US")

        response = {
            "processed_text": "No phone numbers here",
        }

        result = strategy.run(privateai_reponse=response)

        assert result["processed_text"] == "No phone numbers here"

    def test_non_phone_entities_ignored(self):
        """Test non-phone entities are not replaced."""
        strategy = PhoneNumberReplaceStrategy(phone_number_region="US")

        response = {
            "processed_text": "I am 25 years old",
            "entities": [
                {"best_label": "AGE", "text": "25", "start": 5, "end": 7},
            ],
        }

        result = strategy.run(privateai_reponse=response)

        assert result["processed_text"] == "I am 25 years old"


class TestAgeReplaceStrategy:
    """Test cases for AgeReplaceStrategy."""

    def test_age_replacement(self):
        """Test ages are replaced with [AGE]."""
        strategy = AgeReplaceStrategy()

        response = {
            "processed_text": "I am 25 years old",
            "entities": [
                {"best_label": "AGE", "text": "25", "start": 5, "end": 7},
            ],
        }

        result = strategy.run(privateai_reponse=response)

        assert result["processed_text"] == "I am [AGE] years old"

    def test_no_entities_returns_unchanged(self):
        """Test response without entities is returned unchanged."""
        strategy = AgeReplaceStrategy()

        response = {
            "processed_text": "No ages here",
        }

        result = strategy.run(privateai_reponse=response)

        assert result["processed_text"] == "No ages here"


class TestNoOpReplaceStrategy:
    """Test cases for NoOpReplaceStrategy."""

    def test_noop_returns_unchanged(self):
        """Test NoOp strategy returns response unchanged."""
        strategy = NoOpReplaceStrategy()

        response = {
            "processed_text": "Some text with 555-1234 and age 25",
            "entities": [
                {
                    "best_label": "PHONE_NUMBER",
                    "text": "555-1234",
                    "start": 15,
                    "end": 23,
                },
                {"best_label": "AGE", "text": "25", "start": 32, "end": 34},
            ],
        }

        result = strategy.run(privateai_reponse=response)

        assert result == response


class TestPrivateAIResponseReplaceStrategyFactory:
    """Test cases for PrivateAIResponseReplaceStrategyFactory."""

    def test_factory_creates_phone_and_age_strategies(self, phone_age_config):
        """Test factory creates both phone and age strategies when enabled."""
        strategies = PrivateAIResponseReplaceStrategyFactory.get_strategy(
            privateai_config=phone_age_config, phone_number_region="US"
        )

        assert len(strategies) == 2
        assert any(isinstance(s, PhoneNumberReplaceStrategy) for s in strategies)
        assert any(isinstance(s, AgeReplaceStrategy) for s in strategies)

    def test_factory_creates_phone_only_strategy(self, phone_only_config):
        """Test factory creates only phone strategy when age disabled."""
        strategies = PrivateAIResponseReplaceStrategyFactory.get_strategy(
            privateai_config=phone_only_config, phone_number_region="US"
        )

        assert len(strategies) == 1
        assert isinstance(strategies[0], PhoneNumberReplaceStrategy)

    def test_factory_returns_noop_for_empty_config(self, empty_config):
        """Test factory returns NoOp strategy for empty config."""
        strategies = PrivateAIResponseReplaceStrategyFactory.get_strategy(
            privateai_config=empty_config
        )

        assert len(strategies) == 1
        assert isinstance(strategies[0], NoOpReplaceStrategy)

    def test_factory_handles_missing_entity_detection(self):
        """Test factory handles config without entity_detection section."""
        config = {"some_other_key": "value"}

        strategies = PrivateAIResponseReplaceStrategyFactory.get_strategy(
            privateai_config=config
        )

        assert len(strategies) == 1
        assert isinstance(strategies[0], NoOpReplaceStrategy)

    def test_is_entity_enabled_returns_true_for_enabled_entity(self, phone_age_config):
        """Test _is_entity_enabled correctly identifies enabled entities."""
        assert (
            PrivateAIResponseReplaceStrategyFactory._is_entity_enabled(
                phone_age_config, "PHONE_NUMBER"
            )
            is True
        )
        assert (
            PrivateAIResponseReplaceStrategyFactory._is_entity_enabled(
                phone_age_config, "AGE"
            )
            is True
        )

    def test_is_entity_enabled_returns_false_for_disabled_entity(
        self, phone_age_config
    ):
        """Test _is_entity_enabled returns False for non-enabled entities."""
        assert (
            PrivateAIResponseReplaceStrategyFactory._is_entity_enabled(
                phone_age_config, "EMAIL"
            )
            is False
        )

    def test_phone_region_passed_to_phone_strategy(self, phone_only_config):
        """Test phone_number_region parameter is passed to PhoneNumberReplaceStrategy."""
        strategies = PrivateAIResponseReplaceStrategyFactory.get_strategy(
            privateai_config=phone_only_config, phone_number_region="UK"
        )

        assert len(strategies) == 1
        assert isinstance(strategies[0], PhoneNumberReplaceStrategy)
        assert strategies[0].phone_number_region == "UK"
