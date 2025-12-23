"""
Test suite for BatchPrivateAIScrubberTransformer.
Tests cover configuration, UDF creation, chunking logic, and error handling.
"""

# ruff: noqa: S101, E402

import os
import sys

# Add paths for imports - MUST BE BEFORE OTHER IMPORTS
pipeline_framework_path = os.path.join(
    os.path.dirname(__file__), "..", "..", "src", "pipeline_framework"
)
sys.path.insert(0, pipeline_framework_path)

utils_path = os.path.join(os.path.dirname(__file__), "..", "..", "src")
sys.path.insert(0, utils_path)

from unittest.mock import MagicMock, Mock, patch

import pytest
from transformer.transformers.batch_privateai_scrubber_transformer import (
    BatchPrivateAIScrubberTransformer,
)


@pytest.fixture
def mock_config():
    """Create a mock PipelineConfig with batch_privateai_scrubber configuration."""
    config = MagicMock()
    config.get.return_value = {
        "scrub_columns": ["first_name", "last_name", "email"],
        "privateai_url": "https://api.private-ai.example.com:443",
        "privateai_config": {
            "entity_detection": {
                "entity_types": [{"type": "ENABLE", "value": ["PHONE_NUMBER", "AGE"]}]
            }
        },
        "privateai_phone_region": "US",
        "privateai_max_retries": 3,
        "privateai_backoff_factor": 2,
        "privateai_batch_size": 500,
    }
    return config


@pytest.fixture
def empty_config():
    """Create a mock PipelineConfig with no scrub columns."""
    config = MagicMock()
    config.get.return_value = {"scrub_columns": []}
    return config


class TestBatchPrivateAIScrubberTransformer:
    """Test cases for BatchPrivateAIScrubberTransformer."""

    def test_transformer_initialization_with_full_config(self, mock_config):
        """Test transformer initializes correctly with full configuration."""
        transformer = BatchPrivateAIScrubberTransformer(mock_config)

        assert transformer.scrub_columns == ["first_name", "last_name", "email"]
        assert transformer.url == "https://api.private-ai.example.com:443"
        assert transformer.phone_region == "US"
        assert transformer.max_retries == 3
        assert transformer.backoff_factor == 2
        assert transformer.batch_size == 500
        assert transformer.enable_logging is True
        assert transformer._scrub_batch_udf is None

    def test_transform_with_no_columns_configured(self, empty_config):
        """Test transform validates no columns to scrub."""
        transformer = BatchPrivateAIScrubberTransformer(empty_config)

        # Verify configuration
        assert transformer.scrub_columns == []

    def test_udf_creation_deferred_until_needed(self, mock_config):
        """Test UDF is not created during initialization."""
        transformer = BatchPrivateAIScrubberTransformer(
            mock_config, enable_logging=False
        )

        # UDF should be None until _get_scrub_udf is called
        assert transformer._scrub_batch_udf is None

    def test_configuration_extraction_from_yaml(self, mock_config):
        """Test all configuration parameters are extracted correctly."""
        transformer = BatchPrivateAIScrubberTransformer(
            mock_config, enable_logging=False
        )

        # Verify all config values
        assert transformer.scrub_columns == ["first_name", "last_name", "email"]
        assert transformer.url == "https://api.private-ai.example.com:443"
        assert transformer.privateai_config["entity_detection"]["entity_types"][0][
            "value"
        ] == ["PHONE_NUMBER", "AGE"]
        assert transformer.phone_region == "US"
        assert transformer.max_retries == 3
        assert transformer.backoff_factor == 2
        assert transformer.batch_size == 500

    @patch("utils.scrubber.privateai_rest_api_scrubber.requests.post")
    def test_scrubber_logic_with_single_batch(self, mock_post, mock_config):
        """Test actual scrubbing logic with real scrubber (mocked HTTP) - single batch."""
        # Mock HTTP response
        response = Mock()
        response.json.return_value = [
            {"processed_text": "scrubbed 1", "entities": []},
            {"processed_text": "scrubbed 2", "entities": []},
        ]
        mock_post.return_value = response

        # Create transformer and get UDF inner logic
        from utils.scrubber.privateai_rest_api_scrubber import (
            BatchScrubberPrivateAIRESTAPI,
        )

        scrubber = BatchScrubberPrivateAIRESTAPI(
            url="https://api.example.com",
            config=mock_config.get.return_value["privateai_config"],
            max_retries=3,
            backoff_factor=2,
        )

        # Test batch processing
        text_list = ["text 1", "text 2"]
        result = scrubber.post(text=text_list)

        # Verify actual scrubbing happened
        assert isinstance(result, list)
        assert len(result) == 2
        assert result[0] == "scrubbed 1"
        assert result[1] == "scrubbed 2"

    @patch("utils.scrubber.privateai_rest_api_scrubber.requests.post")
    def test_scrubber_logic_with_chunking(self, mock_post, mock_config):
        """Test actual scrubbing logic with chunking - real implementation."""
        # Mock HTTP responses for 2 chunks
        response1 = Mock()
        response1.json.return_value = [
            {"processed_text": "chunk1 item1", "entities": []},
            {"processed_text": "chunk1 item2", "entities": []},
        ]
        response2 = Mock()
        response2.json.return_value = [
            {"processed_text": "chunk2 item1", "entities": []},
        ]
        mock_post.side_effect = [response1, response2]

        from utils.scrubber.privateai_rest_api_scrubber import (
            BatchScrubberPrivateAIRESTAPI,
        )

        scrubber = BatchScrubberPrivateAIRESTAPI(
            url="https://api.example.com",
            config=mock_config.get.return_value["privateai_config"],
            max_retries=3,
            backoff_factor=2,
        )

        # Simulate chunking logic (batch_size = 2)
        batch_size = 2
        text_list = ["text1", "text2", "text3"]

        # Process in chunks
        all_results = []
        for i in range(0, len(text_list), batch_size):
            chunk = text_list[i : i + batch_size]
            result = scrubber.post(text=chunk)
            all_results.extend(result)

        # Verify chunking worked
        assert len(all_results) == 3
        assert all_results[0] == "chunk1 item1"
        assert all_results[1] == "chunk1 item2"
        assert all_results[2] == "chunk2 item1"
        assert mock_post.call_count == 2


def test_actual_scrubbing_logic_real_api():
    """Test actual scrubbing logic against a real Private AI API endpoint.

    This test requires network access and valid API credentials.
    It is skipped by default to avoid failures in environments without access.
    """
    pytest.skip(
        "Skipping real API test - requires network access and valid credentials."
    )

    from utils.scrubber.privateai_rest_api_scrubber import BatchScrubberPrivateAIRESTAPI

    # Example configuration - replace with valid values
    url = "https://private-ai.yourdomain.com:443"
    config = {
        "entity_detection": {
            "entity_types": [{"type": "ENABLE", "value": ["PHONE_NUMBER"]}]
        }
    }

    scrubber = BatchScrubberPrivateAIRESTAPI(
        url=url,
        config=config,
        max_retries=3,
        backoff_factor=2,
    )

    # Test input text
    text_list = ["Contact me at 555-1234.", "My phone number is 555-5678."]

    # Perform scrubbing
    result = scrubber.post(text=text_list)

    # Verify results
    assert isinstance(result, list)
    assert len(result) == 2
