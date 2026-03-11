import logging
import time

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
    ) -> "MonitoringClient":
        """Factory that reads API key from a Databricks secret scope.

        The method will raise if the secret cannot be fetched or the service is
        unreachable; callers should catch this if they wish to make monitoring
        optional.  Validation is performed by the constructor.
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

    def push_metrics(self, metrics: list[DatadogMetric]) -> None:
        """Push a list of metrics to Datadog.

        Retries up to 5 times on HTTP 408/502/503/504 with exponential backoff.
        Any other exception or the exhaustion of retries is logged and ignored.
        """
        if not metrics:
            return

        # basic validation: names must be str, values numeric, tags list of str
        for m in metrics:
            if not isinstance(m.name, str):
                raise ValueError(f"Metric name must be string, got {type(m.name)}")
            if not isinstance(m.value, (int, float)):
                raise ValueError(f"Metric value must be numeric, got {type(m.value)}")
            if not all(isinstance(t, str) for t in m.tags):
                raise ValueError(f"All tags must be strings, got {m.tags}")

        series_list = [m.to_json() for m in metrics]
        # ensure serialization produced a list of dicts; an array at top level
        # would trigger Datadog 400 error complaining about map vs array.
        for item in series_list:
            if not isinstance(item, dict):
                raise ValueError(f"Metric.to_json() returned non-dict: {item!r}")

        payload = {"series": series_list}

        # sanity check on payload structure
        if not isinstance(payload, dict) or "series" not in payload:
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
                if resp.status_code not in (200, 202):
                    logger.debug("Datadog response body: %s", resp.text)
                if resp.status_code == 400:
                    # provide a clear error including payload
                    raise requests.exceptions.HTTPError(
                        f"Datadog rejected payload: {resp.text}", response=resp
                    )
                if resp.status_code in (408, 502, 503, 504):
                    raise requests.exceptions.RequestException(
                        f"retryable status {resp.status_code}"
                    )
                resp.raise_for_status()
                return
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
        # if we exhausted retries, raise the last exception
        if last_exc:
            raise last_exc
