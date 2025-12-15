# ruff: noqa: S101, E402
import os
import sys
import types

import pytest

# Add paths
utils_path = os.path.join(os.path.dirname(__file__), "..", "..", "src")
sys.path.insert(0, utils_path)

from utils.scrubber.privateai_rest_api_scrubber import BatchScrubberPrivateAIRESTAPI


@pytest.fixture
def privateai_config_enable_phone_age():
    """Config with PHONE_NUMBER and AGE entities enabled."""
    return {
        "entity_detection": {
            "entity_types": [
                {"type": "ENABLE", "value": ["PHONE_NUMBER", "AGE"]},
            ],
            "return_entity": True,
        }
    }


class _FakeResponse:
    """Mock requests.Response object for testing."""

    def __init__(self, payload):
        self._payload = payload

    def json(self):
        return self._payload

    def raise_for_status(self):
        return None


# ===== RESPONSE PARSING TESTS =====


def test_response_parse_applies_replace_strategies(
    privateai_config_enable_phone_age, sample_privateai_batch_response
):
    """
    Test that response_parse applies replacement strategies.
    Verifies OUTPUT VALUES after strategy application.
    """
    scrubber = BatchScrubberPrivateAIRESTAPI(
        url="http://fake-private-ai",
        config=privateai_config_enable_phone_age,
        api_key=None,
    )

    response = _FakeResponse(sample_privateai_batch_response)
    processed = scrubber.response_parse(response)

    # Both phone and age should be replaced
    assert processed == [
        "Call me at [PHONE_NUMBER]. I am [AGE] years old.",
        "Email me at [PHONE_NUMBER], age [AGE].",
    ]
    assert isinstance(processed, list)
    assert len(processed) == 2


# ===== PAYLOAD CONSTRUCTION AND REQUEST TESTS =====


def test_post_builds_payload_and_calls_requests(
    monkeypatch, privateai_config_enable_phone_age, sample_privateai_batch_response
):
    """
    Test that post() builds correct payload and makes request.
    Verifies OUTPUT payload structure, headers, and endpoint.
    """
    called = types.SimpleNamespace(args=None, kwargs=None)

    def fake_post(url, json, headers, timeout):
        called.args = (url,)
        called.kwargs = {"json": json, "headers": headers, "timeout": timeout}
        return _FakeResponse(sample_privateai_batch_response)

    monkeypatch.setattr(
        "utils.scrubber.privateai_rest_api_scrubber.requests.post", fake_post
    )

    scrubber = BatchScrubberPrivateAIRESTAPI(
        url="http://fake-private-ai:443",
        config=privateai_config_enable_phone_age,
        api_key="API-KEY",
    )

    result = scrubber.post(text="hello world")

    # Verify result
    assert result == [
        "Call me at [PHONE_NUMBER]. I am [AGE] years old.",
        "Email me at [PHONE_NUMBER], age [AGE].",
    ]

    # Verify payload structure
    payload = called.kwargs["json"]
    assert payload["text"] == ["hello world"]
    assert payload["link_batch"] is False

    # Verify headers and endpoint
    assert called.kwargs["headers"].get("x-api-key") == "API-KEY"
    assert called.kwargs["headers"].get("Content-Type") == "application/json"
    assert called.kwargs["timeout"] > 0
    assert "process/text" in called.args[0]


# ===== END-TO-END SCRUBBING TESTS =====


def test_actual_scrubbing_with_batch_input(
    monkeypatch, privateai_config_enable_phone_age, sample_privateai_batch_response
):
    """
    Test that post() processes batch input and returns scrubbed results.
    Verifies OUTPUT contains replaced entities.
    """

    def fake_post(url, json, headers, timeout):
        return _FakeResponse(sample_privateai_batch_response)

    monkeypatch.setattr(
        "utils.scrubber.privateai_rest_api_scrubber.requests.post", fake_post
    )

    scrubber = BatchScrubberPrivateAIRESTAPI(
        url="http://fake-private-ai",
        config=privateai_config_enable_phone_age,
        api_key=None,
    )

    result = scrubber.post(text="Call me at 5551234567. I am 25 years old.")

    assert isinstance(result, list)
    assert len(result) == 2
    assert all("[PHONE_NUMBER]" in text or "[AGE]" in text for text in result)


def test_scrubber_handles_none_input(monkeypatch, privateai_config_enable_phone_age):
    """
    Test that post() handles None input gracefully.
    Verifies OUTPUT returns empty string for None (inherited behavior).
    """
    scrubber = BatchScrubberPrivateAIRESTAPI(
        url="http://fake-private-ai",
        config=privateai_config_enable_phone_age,
        api_key=None,
    )

    result = scrubber.post(text=None)

    # Inherited behavior from parent class returns empty string
    assert result == ""
    assert isinstance(result, str)


def test_scrubber_handles_empty_list(
    monkeypatch, privateai_config_enable_phone_age, sample_privateai_batch_response
):
    """
    Test that post() handles empty list input.
    Verifies OUTPUT handles empty batch correctly.
    """

    def fake_post(url, json, headers, timeout):
        # Return empty batch response
        return _FakeResponse([])

    monkeypatch.setattr(
        "utils.scrubber.privateai_rest_api_scrubber.requests.post", fake_post
    )

    scrubber = BatchScrubberPrivateAIRESTAPI(
        url="http://fake-private-ai",
        config=privateai_config_enable_phone_age,
        api_key=None,
    )

    result = scrubber.post(text=[])

    assert result == []
    assert isinstance(result, list)


def test_scrubber_handles_multiple_texts_in_list(
    monkeypatch, privateai_config_enable_phone_age
):
    """
    Test that post() handles list of multiple texts.
    Verifies OUTPUT processes all texts in batch.
    """
    batch_response = [
        {
            "processed_text": "Text [PHONE_NUMBER]",
            "entities": [{"best_label": "PHONE_NUMBER", "text": "5551234567"}],
        },
        {
            "processed_text": "Text [AGE]",
            "entities": [{"best_label": "AGE", "text": "25"}],
        },
        {
            "processed_text": "Text [PHONE_NUMBER]",
            "entities": [{"best_label": "PHONE_NUMBER", "text": "9876543210"}],
        },
    ]

    def fake_post(url, json, headers, timeout):
        return _FakeResponse(batch_response)

    monkeypatch.setattr(
        "utils.scrubber.privateai_rest_api_scrubber.requests.post", fake_post
    )

    scrubber = BatchScrubberPrivateAIRESTAPI(
        url="http://fake-private-ai",
        config=privateai_config_enable_phone_age,
        api_key=None,
    )

    result = scrubber.post(text=["text1", "text2", "text3"])

    assert len(result) == 3
    assert result[0] == "Text [PHONE_NUMBER]"
    assert result[1] == "Text [AGE]"
    assert result[2] == "Text [PHONE_NUMBER]"


def test_scrubber_preserves_order(monkeypatch, privateai_config_enable_phone_age):
    """
    Test that post() preserves order of input texts.
    Verifies OUTPUT maintains same order as input.
    """
    batch_response = [
        {"processed_text": "First", "entities": []},
        {"processed_text": "Second", "entities": []},
        {"processed_text": "Third", "entities": []},
    ]

    def fake_post(url, json, headers, timeout):
        return _FakeResponse(batch_response)

    monkeypatch.setattr(
        "utils.scrubber.privateai_rest_api_scrubber.requests.post", fake_post
    )

    scrubber = BatchScrubberPrivateAIRESTAPI(
        url="http://fake-private-ai",
        config=privateai_config_enable_phone_age,
        api_key=None,
    )

    result = scrubber.post(text=["First", "Second", "Third"])

    assert result == ["First", "Second", "Third"]


def test_scrubber_with_no_entities_in_response(
    monkeypatch, privateai_config_enable_phone_age
):
    """
    Test that post() handles responses with no entities detected.
    Verifies OUTPUT preserves original text when no PII found.
    """
    batch_response = [
        {"processed_text": "Hello world", "entities": []},
        {"processed_text": "This is a test", "entities": []},
    ]

    def fake_post(url, json, headers, timeout):
        return _FakeResponse(batch_response)

    monkeypatch.setattr(
        "utils.scrubber.privateai_rest_api_scrubber.requests.post", fake_post
    )

    scrubber = BatchScrubberPrivateAIRESTAPI(
        url="http://fake-private-ai",
        config=privateai_config_enable_phone_age,
        api_key=None,
    )

    result = scrubber.post(text=["Hello world", "This is a test"])

    assert result == ["Hello world", "This is a test"]


def test_response_parse_with_single_strategy(monkeypatch):
    """
    Test that response_parse works with only one strategy enabled.
    Verifies OUTPUT applies only the enabled strategy.
    """
    config_phone_only = {
        "entity_detection": {
            "entity_types": [
                {"type": "ENABLE", "value": ["PHONE_NUMBER"]},
            ],
            "return_entity": True,
        }
    }

    response_data = [
        {
            "processed_text": "Call 5551234567, age 25",
            "entities": [
                {"best_label": "PHONE_NUMBER", "text": "5551234567"},
                {"best_label": "AGE", "text": "25"},
            ],
        }
    ]

    scrubber = BatchScrubberPrivateAIRESTAPI(
        url="http://fake-private-ai",
        config=config_phone_only,
        api_key=None,
    )

    response = _FakeResponse(response_data)
    processed = scrubber.response_parse(response)

    # Only phone should be replaced, age should remain
    assert "[PHONE_NUMBER]" in processed[0]
    assert "[AGE]" not in processed[0]
    assert "25" in processed[0]


def test_initialization_with_custom_parameters(monkeypatch):
    """
    Test that scrubber initializes with custom parameters.
    Verifies initialization stores all custom values.
    """
    config = {
        "entity_detection": {
            "entity_types": [
                {"type": "ENABLE", "value": ["PHONE_NUMBER", "EMAIL"]},
            ],
            "return_entity": True,
        }
    }

    scrubber = BatchScrubberPrivateAIRESTAPI(
        url="http://custom-url:9999",
        config=config,
        api_key="custom-key-123",
        backoff_factor=5,
        api_url="v2/scrub",
        phone_number_region="UK",
        max_retries=10,
    )

    # Private attributes use parent class name mangling
    assert (
        scrubber._ScrubberPrivateAIRESTAPI__endpoint_url
        == "http://custom-url:9999/v2/scrub"
    )
    assert scrubber._ScrubberPrivateAIRESTAPI__max_retries == 10
    assert scrubber._ScrubberPrivateAIRESTAPI__backoff_factor == 5
    assert scrubber._ScrubberPrivateAIRESTAPI__headers["x-api-key"] == "custom-key-123"


def test_scrubber_with_empty_config(monkeypatch, sample_privateai_batch_response):
    """
    Test that scrubber works with empty config (no entities enabled).
    Verifies OUTPUT uses NoOp strategy when no config provided.
    """

    def fake_post(url, json, headers, timeout):
        # Return response without replacements
        return _FakeResponse(
            [
                {"processed_text": "Call 5551234567, age 25", "entities": []},
            ]
        )

    monkeypatch.setattr(
        "utils.scrubber.privateai_rest_api_scrubber.requests.post", fake_post
    )

    scrubber = BatchScrubberPrivateAIRESTAPI(
        url="http://fake-private-ai",
        config={},  # Empty config
        api_key=None,
    )

    result = scrubber.post(text="Call 5551234567, age 25")

    # With empty config and NoOp strategy, text should remain unchanged
    assert result == ["Call 5551234567, age 25"]
