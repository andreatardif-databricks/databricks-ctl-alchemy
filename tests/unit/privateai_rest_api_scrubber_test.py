"""
Test suite for Private AI REST API scrubber classes.
Tests cover API initialization, retry logic, batch processing, and error handling.
"""

# ruff: noqa: S101, E402

import os
import sys

# Add paths for imports
utils_path = os.path.join(os.path.dirname(__file__), "..", "..", "src")
sys.path.insert(0, utils_path)

from unittest.mock import Mock, patch

import pytest
import requests

from utils.scrubber.privateai_rest_api_scrubber import (
    BatchScrubberPrivateAIRESTAPI,
    ScrubberPrivateAIRESTAPI,
)


@pytest.fixture
def basic_config():
    """Basic Private AI configuration with phone and age entities enabled."""
    return {
        "entity_detection": {
            "entity_types": [{"type": "ENABLE", "value": ["PHONE_NUMBER", "AGE"]}]
        }
    }


@pytest.fixture
def mock_response_single():
    """Mock response for single text processing."""
    mock = Mock()
    mock.json.return_value = [
        {
            "processed_text": "Call [PHONE_NUMBER]",
            "entities": [
                {
                    "best_label": "PHONE_NUMBER",
                    "text": "555-1234",
                    "start": 5,
                    "end": 13,
                }
            ],
        }
    ]
    return mock


@pytest.fixture
def mock_response_batch():
    """Mock response for batch text processing."""
    mock = Mock()
    mock.json.return_value = [
        {
            "processed_text": "Call [PHONE_NUMBER]",
            "entities": [
                {
                    "best_label": "PHONE_NUMBER",
                    "text": "555-1234",
                    "start": 5,
                    "end": 13,
                }
            ],
        },
        {
            "processed_text": "I am [AGE] years old",
            "entities": [{"best_label": "AGE", "text": "25", "start": 5, "end": 7}],
        },
    ]
    return mock


class TestScrubberPrivateAIRESTAPI:
    """Test cases for ScrubberPrivateAIRESTAPI class."""

    def test_initialization_with_full_config(self, basic_config):
        """Test scrubber initializes with all parameters."""
        scrubber = ScrubberPrivateAIRESTAPI(
            url="https://api.local_test.com",
            config=basic_config,
            api_key="test-key",
            backoff_factor=2,
            api_url="process/text",
            phone_number_region="US",
            max_retries=5,
        )

        assert (
            scrubber._ScrubberPrivateAIRESTAPI__endpoint_url
            == "https://api.local_test.com/process/text"
        )
        assert scrubber._ScrubberPrivateAIRESTAPI__backoff_factor == 2
        assert scrubber._ScrubberPrivateAIRESTAPI__max_retries == 5
        assert "x-api-key" in scrubber._ScrubberPrivateAIRESTAPI__headers
        assert len(scrubber.response_replacer_strategies) == 2  # Phone and Age

    def test_initialization_without_api_key(self, basic_config):
        """Test scrubber initializes without API key (no x-api-key header)."""
        scrubber = ScrubberPrivateAIRESTAPI(
            url="https://api.local_test.com",
            config=basic_config,
        )

        headers = scrubber._ScrubberPrivateAIRESTAPI__headers
        assert "x-api-key" not in headers
        assert headers["Content-Type"] == "application/json"

    @patch("utils.scrubber.privateai_rest_api_scrubber.requests.post")
    def test_post_with_string_converts_to_list(
        self, mock_post, basic_config, mock_response_single
    ):
        """Test post method converts single string to list format."""
        mock_post.return_value = mock_response_single

        scrubber = ScrubberPrivateAIRESTAPI(
            url="https://api.local_test.com",
            config=basic_config,
        )

        scrubber.post(text="Call me at 555-1234")

        # Verify request was made with list format
        call_args = mock_post.call_args
        assert isinstance(call_args[1]["json"]["text"], list)
        assert len(call_args[1]["json"]["text"]) == 1

    @patch("utils.scrubber.privateai_rest_api_scrubber.requests.post")
    def test_post_with_list_keeps_list_format(
        self, mock_post, basic_config, mock_response_batch
    ):
        """Test post method accepts list of strings."""
        mock_post.return_value = mock_response_batch

        scrubber = ScrubberPrivateAIRESTAPI(
            url="https://api.local_test.com",
            config=basic_config,
        )

        scrubber.post(text=["Call me", "I am 25"])

        # Verify request was made with list
        call_args = mock_post.call_args
        assert isinstance(call_args[1]["json"]["text"], list)
        assert len(call_args[1]["json"]["text"]) == 2

    @patch("utils.scrubber.privateai_rest_api_scrubber.requests.post")
    def test_post_with_none_returns_empty_string(self, mock_post, basic_config):
        """Test post method returns empty string for None input."""
        scrubber = ScrubberPrivateAIRESTAPI(
            url="https://api.local_test.com",
            config=basic_config,
        )

        result = scrubber.post(text=None)

        assert result == ""
        mock_post.assert_not_called()

    @patch("utils.scrubber.privateai_rest_api_scrubber.requests.post")
    def test_retry_logic_on_timeout(self, mock_post, basic_config):
        """Test exponential backoff retry on timeout errors."""
        # Simulate timeout then success
        mock_post.side_effect = [
            requests.exceptions.Timeout("Connection timeout"),
            Mock(json=lambda: [{"processed_text": "result", "entities": []}]),
        ]

        scrubber = ScrubberPrivateAIRESTAPI(
            url="https://api.local_test.com",
            config=basic_config,
            max_retries=3,
            backoff_factor=1,
        )

        with patch("time.sleep") as mock_sleep:
            scrubber.post(text="test")

            # Should retry once and succeed
            assert mock_post.call_count == 2
            mock_sleep.assert_called_once()

    @patch("utils.scrubber.privateai_rest_api_scrubber.requests.post")
    def test_retry_exhaustion_raises_error(self, mock_post, basic_config):
        """Test RuntimeError raised when all retries exhausted."""
        mock_post.side_effect = requests.exceptions.Timeout("Timeout")

        scrubber = ScrubberPrivateAIRESTAPI(
            url="https://api.local_test.com",
            config=basic_config,
            max_retries=2,
            backoff_factor=1,
        )

        with patch("time.sleep"):
            with pytest.raises(RuntimeError, match="timed out"):
                scrubber.post(text="test")

            # Should try initial + 2 retries = 3 total
            assert mock_post.call_count == 3

    @patch("utils.scrubber.privateai_rest_api_scrubber.requests.post")
    def test_unexpected_exception_propagates(self, mock_post, basic_config):
        """Test unexpected exceptions are propagated."""
        mock_post.side_effect = ValueError("Unexpected error")

        scrubber = ScrubberPrivateAIRESTAPI(
            url="https://api.local_test.com",
            config=basic_config,
        )

        with pytest.raises(ValueError, match="Unexpected error"):
            scrubber.post(text="test")

    def test_response_parse_applies_strategies(self, basic_config):
        """Test response_parse applies all configured strategies."""
        scrubber = ScrubberPrivateAIRESTAPI(
            url="https://api.local_test.com",
            config=basic_config,
        )

        mock_response = Mock()
        mock_response.json.return_value = [
            {
                "processed_text": "Call 555-1234, I am 25",
                "entities": [
                    {
                        "best_label": "PHONE_NUMBER",
                        "text": "555-1234",
                        "start": 5,
                        "end": 13,
                    },
                    {"best_label": "AGE", "text": "25", "start": 19, "end": 21},
                ],
            }
        ]

        result = scrubber.response_parse(mock_response)

        # Both phone and age should be replaced
        assert "[PHONE_NUMBER]" in result
        assert "[AGE]" in result


class TestBatchScrubberPrivateAIRESTAPI:
    """Test cases for BatchScrubberPrivateAIRESTAPI class."""

    def test_batch_scrubber_inherits_from_base(self, basic_config):
        """Test BatchScrubberPrivateAIRESTAPI inherits from ScrubberPrivateAIRESTAPI."""
        scrubber = BatchScrubberPrivateAIRESTAPI(
            url="https://api.local_test.com",
            config=basic_config,
        )

        assert isinstance(scrubber, ScrubberPrivateAIRESTAPI)

    def test_batch_response_parse_returns_list(self, basic_config):
        """Test batch response_parse returns list of processed texts."""
        scrubber = BatchScrubberPrivateAIRESTAPI(
            url="https://api.local_test.com",
            config=basic_config,
        )

        mock_response = Mock()
        mock_response.json.return_value = [
            {
                "processed_text": "Call 555-1234",
                "entities": [
                    {
                        "best_label": "PHONE_NUMBER",
                        "text": "555-1234",
                        "start": 5,
                        "end": 13,
                    }
                ],
            },
            {
                "processed_text": "I am 25",
                "entities": [{"best_label": "AGE", "text": "25", "start": 5, "end": 7}],
            },
        ]

        result = scrubber.response_parse(mock_response)

        assert isinstance(result, list)
        assert len(result) == 2
        assert "[PHONE_NUMBER]" in result[0]
        assert "[AGE]" in result[1]

    @patch("utils.scrubber.privateai_rest_api_scrubber.requests.post")
    def test_batch_post_processes_multiple_texts(self, mock_post, basic_config):
        """Test batch scrubber can process multiple texts in one call."""
        mock_response = Mock()
        mock_response.json.return_value = [
            {"processed_text": "text1", "entities": []},
            {"processed_text": "text2", "entities": []},
        ]
        mock_post.return_value = mock_response

        scrubber = BatchScrubberPrivateAIRESTAPI(
            url="https://api.local_test.com",
            config=basic_config,
        )

        result = scrubber.post(text=["Call me", "I am 25"])

        assert isinstance(result, list)
        assert len(result) == 2
        assert mock_post.call_count == 1
