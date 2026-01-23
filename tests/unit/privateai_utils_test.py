# ruff: noqa: S101, E402

import os
import sys
from unittest.mock import patch

# Add paths for imports
utils_path = os.path.join(os.path.dirname(__file__), "..", "..", "src")
sys.path.insert(0, utils_path)

import pytest

from utils.scrubber.privateai_utils import (
    PrivateAIResponseAgeBucketingReplaceStrategy,
    PrivateAIResponsePhoneNumberReplaceStrategy,
    PrivateAIResponseReplaceStrategyFactory,
)


@pytest.fixture
def phone_age_config():
    return {
        "entity_detection": {
            "entity_types": [{"type": "ENABLE", "value": ["PHONE_NUMBER", "AGE"]}]
        }
    }


@pytest.fixture
def phone_only_config():
    return {
        "entity_detection": {
            "entity_types": [{"type": "ENABLE", "value": ["PHONE_NUMBER"]}]
        }
    }


@pytest.fixture
def empty_config():
    return {}


# --------------------------------------------------
# Phone Number Strategy Tests
# --------------------------------------------------


class TestPrivateAIResponsePhoneNumberReplaceStrategy:
    def test_phone_number_replacement(self):
        strategy = PrivateAIResponsePhoneNumberReplaceStrategy()

        response = {
            "processed_text": "Call me at [PHONE]",
            "entities": [
                {
                    "best_label": "PHONE_NUMBER",
                    "text": "5551234",
                    "processed_text": "PHONE",
                }
            ],
        }

        result = strategy.run(privateai_reponse=response)

        assert result["processed_text"].startswith("Call me at [")

    def test_no_entities_returns_unchanged(self):
        strategy = PrivateAIResponsePhoneNumberReplaceStrategy()

        response = {"processed_text": "No phone numbers here"}

        result = strategy.run(privateai_reponse=response)

        assert result["processed_text"] == "No phone numbers here"

    def test_non_phone_entities_ignored(self):
        strategy = PrivateAIResponsePhoneNumberReplaceStrategy()

        response = {
            "processed_text": "I am [AGE]",
            "entities": [
                {
                    "best_label": "AGE",
                    "text": "25",
                    "processed_text": "AGE",
                }
            ],
        }

        result = strategy.run(privateai_reponse=response)

        assert result["processed_text"] == "I am [AGE]"


# --------------------------------------------------
# Age Bucketing Strategy Tests
# --------------------------------------------------


class TestPrivateAIResponseAgeBucketingReplaceStrategy:
    @patch.object(
        PrivateAIResponseAgeBucketingReplaceStrategy,
        "read_age_buckets_mapping",
        return_value={"25": "25_30"},
    )
    def test_age_replacement(self, mock_mapping):
        strategy = PrivateAIResponseAgeBucketingReplaceStrategy()

        response = {
            "processed_text": "I am [AGE]",
            "entities": [
                {
                    "best_label": "AGE",
                    "text": "25",
                    "processed_text": "AGE",
                }
            ],
        }

        result = strategy.run(privateai_reponse=response)

        assert result["processed_text"] == "I am [AGE: 25_30]"

    @patch.object(
        PrivateAIResponseAgeBucketingReplaceStrategy,
        "read_age_buckets_mapping",
        return_value={},
    )
    def test_no_entities_returns_unchanged(self, mock_mapping):
        strategy = PrivateAIResponseAgeBucketingReplaceStrategy()

        response = {"processed_text": "No ages here"}

        result = strategy.run(privateai_reponse=response)

        assert result["processed_text"] == "No ages here"


# --------------------------------------------------
# Factory Tests
# --------------------------------------------------


class TestPrivateAIResponseReplaceStrategyFactory:
    def test_factory_creates_phone_and_age_strategies(self, phone_age_config):
        with patch.object(
            PrivateAIResponseAgeBucketingReplaceStrategy,
            "read_age_buckets_mapping",
            return_value={},
        ):
            strategies = PrivateAIResponseReplaceStrategyFactory.get_strategy(
                privateai_config=phone_age_config,
                phone_number_region="US",
            )

        assert len(strategies) == 2
        assert any(
            isinstance(s, PrivateAIResponsePhoneNumberReplaceStrategy)
            for s in strategies
        )
        assert any(
            isinstance(s, PrivateAIResponseAgeBucketingReplaceStrategy)
            for s in strategies
        )

    def test_factory_creates_phone_only_strategy(self, phone_only_config):
        strategies = PrivateAIResponseReplaceStrategyFactory.get_strategy(
            privateai_config=phone_only_config,
            phone_number_region="US",
        )

        assert len(strategies) == 1
        assert isinstance(strategies[0], PrivateAIResponsePhoneNumberReplaceStrategy)

    def test_is_entity_enabled(self, phone_age_config):
        assert (
            PrivateAIResponseReplaceStrategyFactory.is_entity_enabled(
                phone_age_config, "PHONE_NUMBER"
            )
            is True
        )
        assert (
            PrivateAIResponseReplaceStrategyFactory.is_entity_enabled(
                phone_age_config, "AGE"
            )
            is True
        )
        assert (
            PrivateAIResponseReplaceStrategyFactory.is_entity_enabled(
                phone_age_config, "EMAIL"
            )
            is False
        )
