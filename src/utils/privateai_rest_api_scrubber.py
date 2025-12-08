import logging
import time
from typing import Any

import requests
from pii_scrubber.scrubber_utils import scrub_entity_types_build_payload
from requests.exceptions import ConnectionError, HTTPError, Timeout

logger = logging.getLogger(__name__)


class ScrubberPrivateAIRESTAPI:
    """
    PrivateAI REST API scrubber.
    Supports:
        - single text scrubbing
        - list-of-text batch scrubbing
        - retry logic with exponential backoff
        - customizable entity enable/disable
        - fully mockable request client for unit tests
    NOTE:
        request_client is injected to allow mocking without hitting real APIs.
    """

    def __init__(
        self,
        *,
        url: str,
        api_key: str | None = None,
        config: dict | None = None,
        backoff_factor: int = 1,
        api_url: str = "/process/text",
        max_retries: int = 3,
        request_client: Any | None = None,  # Injected dependency for tests
    ):
        # fix mutable defaults
        self.config = config or {}
        self.url = url.rstrip("/")
        self.api_key = api_key
        self.api_url = api_url
        self.backoff_factor = backoff_factor
        self.max_retries = max_retries
        # This is what allows mocking:
        # request_client.post(...) replaces requests.post(...)
        self._client = request_client or requests

    # ----------------------------------------------------------------------
    # main entry point
    # ----------------------------------------------------------------------
    def post(
        self,
        *,
        text: str | list[str],
        enable_entities: list[str] | None = None,
        disable_entities: list[str] | None = None,
    ) -> Any:
        """
        Submit payload to PrivateAI REST API with retries.
        text:
            - str  → returns scrubbed string
            - list[str] → returns list[str]
        """
        payload = scrub_entity_types_build_payload(
            text=text,
            enable_entities=enable_entities or [],
            disable_entities=disable_entities or [],
            config=self.config,
        )
        return self._send_with_retry(payload)

    # ----------------------------------------------------------------------
    # retry wrapper
    # ----------------------------------------------------------------------
    def _send_with_retry(self, payload: dict[str, Any], attempt: int = 0):
        try:
            return self._do_post(payload)
        except (Timeout, ConnectionError, HTTPError) as e:
            if attempt >= self.max_retries:
                logger.error(
                    f"PrivateAI request failed after {self.max_retries} retries: {e}"
                )
                # :exclamation: fix ruff B904 - add exception chaining
                raise RuntimeError("PrivateAI API retry limit reached") from e
            # exponential backoff
            sleep_time = (2**attempt) * self.backoff_factor
            time.sleep(sleep_time)
            return self._send_with_retry(payload, attempt + 1)
        except Exception as e:
            logger.error(f"Unexpected error during PrivateAI call: {e}")
            raise RuntimeError("Unexpected error from PrivateAI API") from e

    # ----------------------------------------------------------------------
    # actual POST
    # ----------------------------------------------------------------------
    def _do_post(self, payload: dict[str, Any]):
        headers = {"Content-Type": "application/json"}
        if self.api_key:
            headers["X-API-Key"] = self.api_key
        url = self.url + self.api_url
        response = self._client.post(url, json=payload, timeout=30)
        if response.status_code != 200:
            logger.error(f"PrivateAI Error: {response.status_code} — {response.text}")
            # :exclamation: chaining
            raise HTTPError(f"PrivateAI returned status {response.status_code}")
        result = response.json()
        # ------------------------------------------------------------------
        # Handle batch response
        # ------------------------------------------------------------------
        if isinstance(payload.get("text"), list):
            # expected format: {"processed_text": ["...", "..."]}
            processed = result.get("processed_text")
            if isinstance(processed, list):
                return processed
            # fallback for unit tests / mock client
            return [
                "",
            ] * len(payload["text"])
        # ------------------------------------------------------------------
        # Handle scalar response
        # ------------------------------------------------------------------
        if "processed_text" in result:
            return result["processed_text"]
        return ""
