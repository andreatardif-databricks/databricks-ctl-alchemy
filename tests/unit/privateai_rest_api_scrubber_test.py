"""
Test suite for Private AI REST API scrubber classes.
"""

# ruff: noqa: S101, E402

import os
import sys
from unittest.mock import Mock, patch

# Add paths for imports
utils_path = os.path.join(os.path.dirname(__file__), "..", "..", "src")
sys.path.insert(0, utils_path)

import pytest
import requests

from utils.scrubber.privateai_rest_api_scrubber import (
    BatchScrubberPrivateAIRESTAPI,
    ScrubberPrivateAIRESTAPI,
)
from utils.scrubber.privateai_utils import (
    PrivateAIResponseAgeBucketingReplaceStrategy,
)


@pytest.fixture
def basic_config():
    return {
        "entity_detection": {
            "entity_types": [{"type": "ENABLE", "value": ["PHONE_NUMBER", "AGE"]}]
        }
    }


# --------------------------------------------------
# ScrubberPrivateAIRESTAPI Tests
# --------------------------------------------------


class TestScrubberPrivateAIRESTAPI:
    def test_initialization_with_full_config(self, basic_config):
        scrubber = ScrubberPrivateAIRESTAPI(
            url="https://api.local_test.com",
            config=basic_config,
            api_key="test-key",
            backoff_factor=2,
            api_url="process/text",
            max_retries=5,
        )

        assert scrubber._ScrubberPrivateAIRESTAPI__endpoint_url.endswith(
            "/process/text"
        )
        assert scrubber._ScrubberPrivateAIRESTAPI__backoff_factor == 2
        assert scrubber._ScrubberPrivateAIRESTAPI__max_retries == 5
        assert "x-api-key" in scrubber._ScrubberPrivateAIRESTAPI__headers
        assert len(scrubber.response_replacer_strategies) == 2

    def test_initialization_without_api_key(self, basic_config):
        scrubber = ScrubberPrivateAIRESTAPI(
            url="https://api.local_test.com",
            config=basic_config,
        )

        headers = scrubber._ScrubberPrivateAIRESTAPI__headers
        assert "x-api-key" not in headers
        assert headers["Content-Type"] == "application/json"

    @patch("utils.scrubber.privateai_rest_api_scrubber.requests.post")
    def test_post_with_string_converts_to_list(self, mock_post, basic_config):
        mock_post.return_value = Mock(
            json=lambda: [{"processed_text": "x", "entities": []}]
        )

        scrubber = ScrubberPrivateAIRESTAPI(
            url="https://api.local_test.com",
            config=basic_config,
        )

        scrubber.post(text="Call me")

        call_args = mock_post.call_args
        assert isinstance(call_args[1]["json"]["text"], list)
        assert len(call_args[1]["json"]["text"]) == 1

    @patch("utils.scrubber.privateai_rest_api_scrubber.requests.post")
    def test_post_with_none_returns_empty_string(self, mock_post, basic_config):
        scrubber = ScrubberPrivateAIRESTAPI(
            url="https://api.local_test.com",
            config=basic_config,
        )

        result = scrubber.post(text=None)

        assert result == ""
        mock_post.assert_not_called()

    @patch("utils.scrubber.privateai_rest_api_scrubber.requests.post")
    def test_retry_logic_on_timeout(self, mock_post, basic_config):
        mock_post.side_effect = [
            requests.exceptions.Timeout(),
            Mock(json=lambda: [{"processed_text": "ok", "entities": []}]),
        ]

        scrubber = ScrubberPrivateAIRESTAPI(
            url="https://api.local_test.com",
            config=basic_config,
            max_retries=3,
            backoff_factor=1,
        )

        with patch("time.sleep"):
            scrubber.post(text="test")

        assert mock_post.call_count == 2

    @patch("utils.scrubber.privateai_rest_api_scrubber.requests.post")
    def test_retry_exhaustion_raises_error(self, mock_post, basic_config):
        mock_post.side_effect = requests.exceptions.Timeout()

        scrubber = ScrubberPrivateAIRESTAPI(
            url="https://api.local_test.com",
            config=basic_config,
            max_retries=2,
            backoff_factor=1,
        )

        with patch("time.sleep"):
            with pytest.raises(RuntimeError):
                scrubber.post(text="test")

        assert mock_post.call_count == 3

    def test_response_parse_applies_strategies(self, basic_config):
        with patch.object(
            PrivateAIResponseAgeBucketingReplaceStrategy,
            "read_age_buckets_mapping",
            return_value={"25": "25_30"},
        ):
            scrubber = ScrubberPrivateAIRESTAPI(
                url="https://api.local_test.com",
                config=basic_config,
            )

        mock_response = Mock()
        mock_response.json.return_value = [
            {
                "processed_text": "Call [PHONE], I am [AGE]",
                "entities": [
                    {
                        "best_label": "PHONE_NUMBER",
                        "text": "5551234",
                        "processed_text": "PHONE",
                    },
                    {
                        "best_label": "AGE",
                        "text": "25",
                        "processed_text": "AGE",
                    },
                ],
            }
        ]

        result = scrubber.response_parse(mock_response)

        assert "AGE:" in result
        assert "[" in result


# --------------------------------------------------
# BatchScrubberPrivateAIRESTAPI Tests
# --------------------------------------------------


class TestBatchScrubberPrivateAIRESTAPI:
    def test_batch_scrubber_inherits_from_base(self, basic_config):
        scrubber = BatchScrubberPrivateAIRESTAPI(
            url="https://api.local_test.com",
            config=basic_config,
        )

        assert isinstance(scrubber, ScrubberPrivateAIRESTAPI)

    def test_batch_response_parse_returns_list(self, basic_config):
        with patch.object(
            PrivateAIResponseAgeBucketingReplaceStrategy,
            "read_age_buckets_mapping",
            return_value={"25": "25_30"},
        ):
            scrubber = BatchScrubberPrivateAIRESTAPI(
                url="https://api.local_test.com",
                config=basic_config,
            )

        mock_response = Mock()
        mock_response.json.return_value = [
            {
                "processed_text": "Call [PHONE]",
                "entities": [
                    {
                        "best_label": "PHONE_NUMBER",
                        "text": "5551234",
                        "processed_text": "PHONE",
                    }
                ],
            },
            {
                "processed_text": "I am [AGE]",
                "entities": [
                    {
                        "best_label": "AGE",
                        "text": "25",
                        "processed_text": "AGE",
                    }
                ],
            },
        ]

        result = scrubber.response_parse(mock_response)

        assert isinstance(result, list)
        assert len(result) == 2
        assert "[" in result[0]
        assert "AGE:" in result[1]
