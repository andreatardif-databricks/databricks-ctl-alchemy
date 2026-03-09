import logging
import time
from typing import Optional

import requests
from databricks.sdk.runtime import dbutils

from utils.secret_manager import get_secret_from_databricks_secret_manager

from .metric import DatadogMetric

logger = logging.getLogger(__name__)


class MonitoringClient:
    """Minimal Datadog client for pushing metrics to the v2 series endpoint.

    This class is intentionally lightweight: it does not attempt to model the
    full Datadog Python SDK.  The sole responsibility is to format a list of
    ``DatadogMetric`` objects and deliver them to the API, retrying on a small
    set of transient errors.  Failures are logged but never propagated so that
    monitoring is never allowed to block pipeline work.
    """

    _URL = "https://api.datadoghq.com/api/v2/series"
    _VALIDATE_URL = "https://api.datadoghq.com/api/v1/validate"

    def __init__(self, api_key: str):
        self.api_key = api_key
        # perform simple connectivity check
        try:
            resp = requests.get(
                self._VALIDATE_URL, headers={"DD-API-KEY": api_key}, timeout=5
            )
            resp.raise_for_status()
        except Exception as exc:  # pylint: disable=broad-except
            logger.warning("Datadog validation request failed: %s", exc)
            raise

    @classmethod
    def from_secret_scope(
        cls, secret_scope: str, secret_key: str
    ) -> Optional["MonitoringClient"]:
        """Factory that reads API key from a Databricks secret scope.

        Returns ``None`` if the secret cannot be fetched or the service is
        unreachable.  This makes it easy for callers to simply pass the result
        along and have monitoring silently disabled.
        """
        try:
            api_key = get_secret_from_databricks_secret_manager(
                secret_scope=secret_scope,
                secret_key=secret_key,
                dbutils=dbutils,
            )
            if not api_key:
                logger.warning(
                    "Datadog API key is empty (scope=%s key=%s)",
                    secret_scope,
                    secret_key,
                )
                return None
            return cls(api_key)
        except Exception as exc:  # pylint: disable=broad-except
            logger.warning("Cannot create MonitoringClient: %s", exc)
            return None

    def push_metrics(self, metrics: list[DatadogMetric]) -> None:
        """Push a list of metrics to Datadog.

        Retries up to 5 times on HTTP 408/502/503/504 with exponential backoff.
        Any other exception or the exhaustion of retries is logged and ignored.
        """
        if not metrics:
            return

        payload = {"series": [m.to_json() for m in metrics]}
        headers = {"Content-Type": "application/json", "DD-API-KEY": self.api_key}

        retries = 5
        backoff = 1
        for attempt in range(retries):
            try:
                resp = requests.post(
                    self._URL, headers=headers, json=payload, timeout=10
                )
                if resp.status_code in (408, 502, 503, 504):
                    raise requests.exceptions.RequestException(
                        f"retryable status {resp.status_code}"
                    )
                resp.raise_for_status()
                return
            except requests.exceptions.RequestException as exc:
                if attempt == retries - 1:
                    logger.warning(
                        "Failed to push metrics after %d attempts: %s", retries, exc
                    )
                    return
                logger.debug(
                    "push_metrics attempt %d failed, retrying: %s", attempt + 1, exc
                )
                time.sleep(backoff)
                backoff *= 2
