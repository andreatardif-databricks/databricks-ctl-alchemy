import logging
import os
import sys
import time
from typing import Any

import requests
from databricks.sdk.runtime import dbutils

# Ensure local `utils` package is importable (e.g., when running in environments
# where the repo root isn't automatically on sys.path or a conflicting `utils`
# package is installed in the runtime).
src_path = os.path.abspath(os.path.join(os.path.dirname(__file__), "../.."))
if src_path not in sys.path:
    sys.path.insert(0, src_path)

from utils.secret_manager import get_secret  # noqa: E402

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
        cls,
        secret_scope: str | None = None,
        secret_key: str | None = None,
        datadog_secret_arn: str | None = None,
        aws_region: str = "us-east-1",
        service_credential_name: str | None = None,
    ) -> "MonitoringClient":
        """Factory that reads the Datadog API key from secret storage.

        For dev workspaces we continue to support Databricks secret scopes.
        In higher environments we prefer AWS Secrets Manager with a UC service
        credential.
        """
        api_key = get_secret(
            secret_scope=secret_scope,
            secret_key=secret_key,
            aws_secret_arn=datadog_secret_arn,
            aws_region=aws_region,
            dbutils=dbutils,
            service_credential_name=service_credential_name,
        )
        if not api_key:
            msg = (
                "Datadog API key could not be resolved "
                f"(scope={secret_scope} key={secret_key} arn={datadog_secret_arn})"
            )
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
                "env": val.get("env"),
                "table_name": val.get("table_name"),
            }

            # details may either be provided explicitly or inferred from any
            # leftover keys on the value dict.
            details: list[str] = []
            if isinstance(val.get("details"), list):
                details = list(val["details"])

            reserved = {
                "service",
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
