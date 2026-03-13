import logging
import time
from typing import Any

import requests
from databricks.sdk.runtime import dbutils

from utils.secret_manager import get_secret_from_databricks_secret_manager

logger = logging.getLogger(__name__)


class MonitoringClient:
    """Simple client to send arbitrary log entries to Datadog log intake.

    Accepts a list of pre-formatted dictionaries and POSTs them directly to the
    log endpoint; retries transient errors.  This is intended to support a
    fixed structure produced by ``OperationalMetric``.
    """

    # when operating in "logs" mode we send entries to the log intake API
    _URL = "https://http-intake.logs.datadoghq.com/api/v2/logs"

    def __init__(self, api_key: str):
        self.api_key = api_key
        # no upfront validation needed for log intake; errors will surface
        # when actual requests are made.

    @classmethod
    def from_secret_scope(
        cls, secret_scope: str, secret_key: str
    ) -> "MonitoringClient":
        """Factory that reads API key from a Databricks secret scope.

        Raises if the secret is missing; network errors will be raised when
        `push_metrics` is called rather than here.
        """
        api_key = get_secret_from_databricks_secret_manager(
            secret_scope=secret_scope,
            secret_key=secret_key,
            dbutils=dbutils,
        )
        if not api_key:
            msg = f"Datadog API key is empty (scope={secret_scope} key={secret_key})"
            logger.error(msg)
            raise RuntimeError(msg)
        # constructor does validation and will raise if it fails
        return cls(api_key)

    def push_metrics(
        self,
        entries: list[dict],
    ) -> None:
        """Send a list of prebuilt log dictionaries to the Datadog log intake.

        Each dictionary should already contain fields like ``ddsource`` and any
        labels (`service`, `env`, etc.).  The client simply POSTs the list as
        JSON and retries a small set of transient failures.
        """
        if not entries:
            return

        # transform each raw entry into the required log structure
        payload = []
        for val in entries:
            entry: dict[str, Any] = {
                "ddsource": val.get("ddsource", "databricks"),
                # service default can be overridden via labels passed in val itself
                "service": val.get("service", "Alchemy"),
            }
            # only include optional keys if they are not None; this avoids
            # sending null values that some ingestion pipelines filter out
            for opt in ("pipeline_id", "hostname", "env", "table_name"):
                if val.get(opt) is not None:
                    entry[opt] = val[opt]

            # details may either be provided explicitly or inferred from any
            # leftover keys on the value dict.
            details: list[str] = []
            if isinstance(val.get("details"), list):
                details = list(val["details"])

            reserved = {
                "service",
                "pipeline_id",
                "hostname",
                "env",
                "details",
                "ddsource",
                "table_name",
            }
            for k, v in val.items():
                if k in reserved:
                    continue
                details.append(f"{k}:{v}")

            if details:
                entry["details"] = details
            payload.append(entry)

        # sanity check
        if not isinstance(payload, list):
            raise RuntimeError(f"unexpected payload structure: {payload!r}")
        headers = {"Content-Type": "application/json", "DD-API-KEY": self.api_key}

        retries = 5
        backoff = 1
        last_exc: Exception | None = None
        for attempt in range(retries):
            try:
                logger.debug("Datadog payload: %s", payload)
                resp = requests.post(
                    self._URL, headers=headers, json=payload, timeout=10
                )

                # success codes are 200 OK or 202 Accepted
                if resp.status_code in (200, 202):
                    return

                logger.debug("Datadog response body: %s", resp.text)

                # retry on common transient server errors
                if resp.status_code in (408, 502, 503, 504):
                    raise requests.exceptions.RequestException(
                        f"retryable status {resp.status_code}"
                    )

                # any other non-successful status is considered final
                raise requests.exceptions.HTTPError(
                    f"Status - {resp.status_code} -- Datadog rejected payload: {resp.text} --- Payload - {payload}",
                    response=resp,
                )
            except requests.exceptions.RequestException as exc:
                last_exc = exc
                if attempt == retries - 1:
                    logger.warning(
                        "Failed to push metrics after %d attempts: %s", retries, exc
                    )
                    break
                logger.debug(
                    "push_metrics attempt %d failed, retrying: %s", attempt + 1, exc
                )
                time.sleep(backoff)
                backoff *= 2
        # if we exhausted retries without success, re-raise the last error
        if last_exc:
            raise last_exc
