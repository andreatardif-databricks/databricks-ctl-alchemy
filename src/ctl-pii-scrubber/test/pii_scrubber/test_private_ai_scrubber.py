# ruff: noqa: S101, E402

from unittest.mock import MagicMock, patch

from pii_scrubber.private_ai_scrubber import ScrubberPrivateAI


@patch("pii_scrubber.private_ai_scrubber.PAIClient")
@patch("pii_scrubber.private_ai_scrubber.request_objects")
def test_privateai_scrubber_post(mock_request, mock_client):
    # Mock request builder
    mock_request.process_text_obj.return_value = "REQ"
    # Mock client.process_text
    mock_response = MagicMock()
    mock_response.processed_text = ["cleaned text"]
    mock_client.return_value.process_text.return_value = mock_response
    scrubber = ScrubberPrivateAI(url="test-url", api_key="123", config={})
    result = scrubber.post(text="hello world")
    assert result == "cleaned text"
    # Ensure request builder was called
    mock_request.process_text_obj.assert_called_once()
    mock_client.return_value.process_text.assert_called_once()


@patch("pii_scrubber.private_ai_scrubber.PAIClient")
@patch("pii_scrubber.private_ai_scrubber.request_objects")
def test_privateai_scrubber_extended_post(mock_request, mock_client):
    mock_request.process_text_obj.return_value = "REQ"
    mock_response = MagicMock()
    mock_response.json.return_value = {"foo": "bar"}
    mock_client.return_value.process_text.return_value = mock_response
    scrubber = ScrubberPrivateAI(url="u", api_key=None, config={})
    result = scrubber.extended_post(text="abc")
    assert result == {"foo": "bar"}
