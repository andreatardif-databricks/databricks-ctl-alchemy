# ruff: noqa: S101, E402

from unittest.mock import MagicMock, patch

import pytest
import requests
from pii_scrubber.privateai_rest_api_scrubber import ScrubberPrivateAIRESTAPI


# ---- Helper: mock success API response ----
def mock_success_response(text="processed text after pii removal"):
    mock_resp = MagicMock()
    mock_resp.json.return_value = [{"processed_text": text, "entities": []}]
    mock_resp.status_code = 200
    mock_resp.raise_for_status.return_value = None
    return mock_resp


# ---- Test: Successful API call ----
@patch("requests.post")
def test_rest_api_success(mock_post):
    mock_post.return_value = mock_success_response("clean text")
    scrubber = ScrubberPrivateAIRESTAPI(
        url="https://api.private.ai", config={}, api_key="dummy"
    )
    result = scrubber.post(text="hello world")
    assert result == "clean text"
    mock_post.assert_called_once()


# ---- Test: API call with list of strings ----
@patch("requests.post")
def test_rest_api_success_list_input(mock_post):
    mock_post.return_value = mock_success_response("batched output")
    scrubber = ScrubberPrivateAIRESTAPI(
        url="https://api.private.ai", config={}, api_key="dummy"
    )
    result = scrubber.post(text=["msg1", "msg2"])
    assert result == "batched output"
    assert mock_post.call_count == 1


# ---- Test: Timeout then success (retry logic) ----
@patch("requests.post")
@patch("time.sleep")
def test_rest_api_timeout_then_success(mock_sleep, mock_post):
    timeout_exc = requests.exceptions.Timeout("timeout occurred")
    mock_post.side_effect = [timeout_exc, mock_success_response("after retry")]
    scrubber = ScrubberPrivateAIRESTAPI(
        url="https://api.private.ai",
        config={},
        api_key="dummy",
        max_retries=3,
        backoff_factor=1,
    )
    result = scrubber.post(text="retry me")
    assert result == "after retry"
    assert mock_post.call_count == 2  # retried once


# ---- Test: Timeout on all retries -> RuntimeError ----
@patch("requests.post")
@patch("time.sleep")
def test_rest_api_timeout_all_retries_fail(mock_sleep, mock_post):
    mock_post.side_effect = requests.exceptions.Timeout("timeout")
    scrubber = ScrubberPrivateAIRESTAPI(
        url="https://api.private.ai",
        config={},
        api_key="dummy",
        max_retries=2,
        backoff_factor=1,
    )
    with pytest.raises(RuntimeError) as exc_info:
        scrubber.post(text="fail always")
    assert "timed out" in str(exc_info.value)
    assert mock_post.call_count == 3  # initial + 2 retries


# ---- Test: ConnectionError with retries ----
@patch("requests.post")
def test_rest_api_connection_error(mock_post):
    mock_post.side_effect = requests.exceptions.ConnectionError("conn err")
    scrubber = ScrubberPrivateAIRESTAPI(
        url="https://api.private.ai", config={}, api_key="dummy", max_retries=1
    )
    with pytest.raises(RuntimeError):
        scrubber.post(text="fail conn")
    assert mock_post.call_count == 2


# ---- Test: HTTPError handling ----
@patch("requests.post")
def test_rest_api_http_error(mock_post):
    mock_resp = MagicMock()
    mock_resp.raise_for_status.side_effect = requests.exceptions.HTTPError("500")
    mock_post.return_value = mock_resp
    scrubber = ScrubberPrivateAIRESTAPI(
        url="https://api.private.ai", config={}, api_key="dummy", max_retries=1
    )
    with pytest.raises(RuntimeError):
        scrubber.post(text="server error")


# ---- Test: post_with_entities merges config before request ----
@patch("requests.post")
def test_post_with_entities(mock_post):
    mock_post.return_value = mock_success_response("entity modified text")
    scrubber = ScrubberPrivateAIRESTAPI(
        url="https://api.private.ai", config={}, api_key="dummy"
    )
    result = scrubber.post_with_entities(
        text="test message", enable_entities=["PHONE_NUMBER"], disable_entities=[]
    )
    assert result == "entity modified text"
    payload_sent = mock_post.call_args.kwargs["json"]
    # Verify entity types updated
    assert "entity_detection" in payload_sent
    enabled_types = payload_sent["entity_detection"]["entity_types"][1]["value"]
    assert "PHONE_NUMBER" in enabled_types
