# ruff: noqa: S101, E402
"""
Tests for Private AI scrubber implementations and utilities.

Test Organization:
==================
1. BatchScrubberPrivateAIRESTAPI Tests - Batch API scrubbing
2. ScrubberPrivateAIRESTAPI Tests - Single text scrubbing
3. Response Strategy Tests - Phone number, age, etc.
4. Config Utils Tests - Configuration management
"""

import os
import sys
from unittest.mock import Mock, patch

import pytest
import requests

# Add paths
utils_path = os.path.join(os.path.dirname(__file__), "..", "..", "src")
sys.path.insert(0, utils_path)

from utils.scrubber.privateai_rest_api_scrubber import (
    BatchScrubberPrivateAIRESTAPI,
    ScrubberPrivateAIRESTAPI,
)
from utils.scrubber.privateai_utils import (
    AgeReplaceStrategy,
    NoOpReplaceStrategy,
    PhoneNumberReplaceStrategy,
    PrivateAIResponseReplaceStrategyFactory,
)

# =============================================================================
# ScrubberPrivateAIRESTAPI Tests
# =============================================================================


@pytest.fixture
def mock_response():
    """Mock successful API response."""
    mock = Mock(spec=requests.Response)
    mock.json.return_value = [
        {
            "processed_text": "[NAME_1] contacted us",
            "entities": [],
        }
    ]
    return mock


def test_scrubber_initializes_with_url():
    """Test that scrubber initializes with required URL."""
    scrubber = ScrubberPrivateAIRESTAPI(url="https://api.private.ai:443")
    assert scrubber is not None


def test_scrubber_builds_endpoint_url():
    """Test that endpoint URL is constructed correctly."""
    scrubber = ScrubberPrivateAIRESTAPI(
        url="https://api.private.ai:443", api_url="v3/process/text"
    )
    # Access private attribute for testing
    assert "v3/process/text" in scrubber._ScrubberPrivateAIRESTAPI__endpoint_url


def test_scrubber_post_returns_string():
    """Test that post method returns string."""
    scrubber = ScrubberPrivateAIRESTAPI(url="https://api.private.ai:443")

    with patch("requests.post") as mock_post:
        mock_post.return_value.json.return_value = [
            {"processed_text": "[SCRUBBED]", "entities": []}
        ]
        mock_post.return_value.raise_for_status = Mock()

        result = scrubber.post(text="test")
        assert isinstance(result, str)


def test_scrubber_post_handles_none():
    """Test that post returns empty string for None input."""
    scrubber = ScrubberPrivateAIRESTAPI(url="https://api.private.ai:443")
    result = scrubber.post(text=None)
    assert result == ""


def test_scrubber_converts_string_to_list():
    """Test that single string is converted to list for API."""
    scrubber = ScrubberPrivateAIRESTAPI(url="https://api.private.ai:443")

    with patch("requests.post") as mock_post:
        mock_post.return_value.json.return_value = [
            {"processed_text": "result", "entities": []}
        ]
        mock_post.return_value.raise_for_status = Mock()

        scrubber.post(text="hello")

        # Verify text was sent as list
        call_kwargs = mock_post.call_args[1]
        assert call_kwargs["json"]["text"] == ["hello"]


def test_scrubber_accepts_list_input():
    """Test that list of texts is accepted."""
    scrubber = ScrubberPrivateAIRESTAPI(url="https://api.private.ai:443")

    with patch("requests.post") as mock_post:
        mock_post.return_value.json.return_value = [
            {"processed_text": "result", "entities": []}
        ]
        mock_post.return_value.raise_for_status = Mock()

        scrubber.post(text=["hello", "world"])

        call_kwargs = mock_post.call_args[1]
        assert call_kwargs["json"]["text"] == ["hello", "world"]


def test_scrubber_retries_on_timeout():
    """Test that scrubber retries on timeout."""
    scrubber = ScrubberPrivateAIRESTAPI(
        url="https://api.private.ai:443", max_retries=2, backoff_factor=0.1
    )

    with patch("requests.post") as mock_post:
        mock_post.side_effect = [
            requests.exceptions.Timeout(),
            Mock(
                json=Mock(return_value=[{"processed_text": "success", "entities": []}])
            ),
        ]

        with patch("time.sleep"):  # Skip actual sleep
            result = scrubber.post(text="test")
            assert result == "success"
            assert mock_post.call_count == 2


def test_scrubber_raises_after_max_retries():
    """Test that scrubber raises RuntimeError after max retries."""
    scrubber = ScrubberPrivateAIRESTAPI(
        url="https://api.private.ai:443", max_retries=2, backoff_factor=0.1
    )

    with patch("requests.post") as mock_post:
        mock_post.side_effect = requests.exceptions.Timeout()

        with patch("time.sleep"):
            with pytest.raises(
                RuntimeError, match="Request timed out while connecting to Private AI"
            ):
                scrubber.post(text="test")


def test_scrubber_handles_http_error():
    """Test that scrubber handles HTTP errors."""
    scrubber = ScrubberPrivateAIRESTAPI(url="https://api.private.ai:443", max_retries=1)

    with patch("requests.post") as mock_post:
        mock_post.return_value.raise_for_status.side_effect = (
            requests.exceptions.HTTPError("500 Server Error")
        )

        with patch("time.sleep"):
            with pytest.raises(RuntimeError, match="HTTP error occurred"):
                scrubber.post(text="test")


def test_scrubber_handles_connection_error():
    """Test that scrubber handles connection errors."""
    scrubber = ScrubberPrivateAIRESTAPI(url="https://api.private.ai:443", max_retries=1)

    with patch("requests.post") as mock_post:
        mock_post.side_effect = requests.exceptions.ConnectionError()

        with patch("time.sleep"):
            with pytest.raises(
                RuntimeError, match="Failed to connect to Private AI API"
            ):
                scrubber.post(text="test")


# =============================================================================
# BatchScrubberPrivateAIRESTAPI Tests
# =============================================================================


def test_batch_scrubber_inherits_from_base():
    """Test that BatchScrubber inherits from base scrubber."""
    batch_scrubber = BatchScrubberPrivateAIRESTAPI(url="https://api.private.ai:443")
    assert isinstance(batch_scrubber, ScrubberPrivateAIRESTAPI)


def test_batch_scrubber_response_parse_returns_list():
    """Test that batch scrubber returns list of processed texts."""
    batch_scrubber = BatchScrubberPrivateAIRESTAPI(url="https://api.private.ai:443")

    mock_response = Mock()
    mock_response.json.return_value = [
        {"processed_text": "text1", "entities": []},
        {"processed_text": "text2", "entities": []},
    ]

    result = batch_scrubber.response_parse(mock_response)
    assert result == ["text1", "text2"]
    assert isinstance(result, list)


def test_batch_scrubber_applies_strategies_to_all_responses():
    """Test that batch scrubber applies replace strategies to all responses."""
    batch_scrubber = BatchScrubberPrivateAIRESTAPI(url="https://api.private.ai:443")

    # Mock strategy
    mock_strategy = Mock()
    mock_strategy.run = Mock(side_effect=lambda privateai_reponse: privateai_reponse)
    batch_scrubber.response_replacer_strategies = [mock_strategy]

    mock_response = Mock()
    mock_response.json.return_value = [
        {"processed_text": "text1"},
        {"processed_text": "text2"},
    ]

    batch_scrubber.response_parse(mock_response)

    # Verify strategy was called for each response
    assert mock_strategy.run.call_count == 2


# =============================================================================
# Response Strategy Tests
# =============================================================================


def test_phone_number_strategy_replaces_phone():
    """Test that PhoneNumberReplaceStrategy replaces phone numbers."""
    strategy = PhoneNumberReplaceStrategy()

    response = {
        "processed_text": "Call me at 555-1234",
        "entities": [{"best_label": "PHONE_NUMBER", "text": "555-1234"}],
    }

    result = strategy.run(privateai_reponse=response)
    assert "[PHONE_NUMBER]" in result["processed_text"]
    assert "555-1234" not in result["processed_text"]


def test_phone_number_strategy_no_entities():
    """Test PhoneNumberReplaceStrategy with no entities."""
    strategy = PhoneNumberReplaceStrategy()

    response = {"processed_text": "Hello world"}

    result = strategy.run(privateai_reponse=response)
    assert result["processed_text"] == "Hello world"


def test_age_strategy_replaces_age():
    """Test that AgeReplaceStrategy replaces age values."""
    strategy = AgeReplaceStrategy()

    response = {
        "processed_text": "I am 25 years old",
        "entities": [{"best_label": "AGE", "text": "25"}],
    }

    result = strategy.run(privateai_reponse=response)
    assert "[AGE]" in result["processed_text"]
    assert "25" not in result["processed_text"]


def test_age_strategy_no_entities():
    """Test AgeReplaceStrategy with no entities."""
    strategy = AgeReplaceStrategy()

    response = {"processed_text": "Hello world"}

    result = strategy.run(privateai_reponse=response)
    assert result["processed_text"] == "Hello world"


def test_noop_strategy_returns_unchanged():
    """Test that NoOpReplaceStrategy returns response unchanged."""
    strategy = NoOpReplaceStrategy()

    response = {"processed_text": "test", "entities": []}

    result = strategy.run(privateai_reponse=response)
    assert result == response


# =============================================================================
# Strategy Factory Tests
# =============================================================================


def test_factory_returns_noop_for_empty_config():
    """Test that factory returns NoOp strategy for empty config."""
    strategies = PrivateAIResponseReplaceStrategyFactory.get_strategy(
        privateai_config=None
    )

    assert len(strategies) == 1
    assert isinstance(strategies[0], NoOpReplaceStrategy)


def test_factory_returns_phone_strategy_when_enabled():
    """Test that factory returns PhoneNumberReplaceStrategy when enabled."""
    config = {
        "entity_detection": {
            "entity_types": [{"type": "ENABLE", "value": ["PHONE_NUMBER"]}]
        }
    }

    strategies = PrivateAIResponseReplaceStrategyFactory.get_strategy(
        privateai_config=config
    )

    phone_strategies = [
        s for s in strategies if isinstance(s, PhoneNumberReplaceStrategy)
    ]
    assert len(phone_strategies) == 1


def test_factory_returns_age_strategy_when_enabled():
    """Test that factory returns AgeReplaceStrategy when enabled."""
    config = {
        "entity_detection": {"entity_types": [{"type": "ENABLE", "value": ["AGE"]}]}
    }

    strategies = PrivateAIResponseReplaceStrategyFactory.get_strategy(
        privateai_config=config
    )

    age_strategies = [s for s in strategies if isinstance(s, AgeReplaceStrategy)]
    assert len(age_strategies) == 1


def test_factory_returns_multiple_strategies():
    """Test that factory returns multiple strategies when multiple entities enabled."""
    config = {
        "entity_detection": {
            "entity_types": [{"type": "ENABLE", "value": ["PHONE_NUMBER", "AGE"]}]
        }
    }

    strategies = PrivateAIResponseReplaceStrategyFactory.get_strategy(
        privateai_config=config
    )

    assert len(strategies) == 2
    assert any(isinstance(s, PhoneNumberReplaceStrategy) for s in strategies)
    assert any(isinstance(s, AgeReplaceStrategy) for s in strategies)


def test_factory_respects_phone_region():
    """Test that factory passes phone_number_region to PhoneNumberReplaceStrategy."""
    config = {
        "entity_detection": {
            "entity_types": [{"type": "ENABLE", "value": ["PHONE_NUMBER"]}]
        }
    }

    strategies = PrivateAIResponseReplaceStrategyFactory.get_strategy(
        privateai_config=config, phone_number_region="UK"
    )

    phone_strategy = [
        s for s in strategies if isinstance(s, PhoneNumberReplaceStrategy)
    ][0]
    assert phone_strategy.phone_number_region == "UK"


def test_factory_returns_noop_when_no_entities_enabled():
    """Test that factory returns NoOp when entity_detection exists but nothing enabled."""
    config = {"entity_detection": {"entity_types": []}}

    strategies = PrivateAIResponseReplaceStrategyFactory.get_strategy(
        privateai_config=config
    )

    assert len(strategies) == 1
    assert isinstance(strategies[0], NoOpReplaceStrategy)


# =============================================================================
# Post with Entities Tests
# =============================================================================


def test_post_with_entities_enables_specific_entities():
    """Test that post_with_entities enables specific entities."""
    scrubber = ScrubberPrivateAIRESTAPI(url="https://api.private.ai:443")

    with patch("requests.post") as mock_post:
        mock_post.return_value.json.return_value = [
            {"processed_text": "result", "entities": []}
        ]
        mock_post.return_value.raise_for_status = Mock()

        scrubber.post_with_entities(text="test", enable_entities=["EMAIL"])

        # Verify config was modified
        call_kwargs = mock_post.call_args[1]
        payload = call_kwargs["json"]
        assert "entity_detection" in payload


def test_post_with_entities_disables_specific_entities():
    """Test that post_with_entities disables specific entities."""
    scrubber = ScrubberPrivateAIRESTAPI(url="https://api.private.ai:443")

    with patch("requests.post") as mock_post:
        mock_post.return_value.json.return_value = [
            {"processed_text": "result", "entities": []}
        ]
        mock_post.return_value.raise_for_status = Mock()

        scrubber.post_with_entities(text="test", disable_entities=["NAME"])

        call_kwargs = mock_post.call_args[1]
        payload = call_kwargs["json"]
        assert "entity_detection" in payload


def test_post_with_entities_handles_none():
    """Test that post_with_entities returns empty string for None."""
    scrubber = ScrubberPrivateAIRESTAPI(url="https://api.private.ai:443")
    result = scrubber.post_with_entities(text=None)
    assert result == ""
