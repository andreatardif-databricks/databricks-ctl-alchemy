import logging
import time
from typing import Any

from .metric import DatadogMetric

logger = logging.getLogger(__name__)


class OperationalMetric:
    """Context manager for collecting per-table operational metrics.

    The class is intentionally simple: callers register counts or status
    changes explicitly and the metrics are pushed in a single batch when
    ``send_metrics()`` is invoked (typically at the end of a table run).

    The metrics that are surfaced in the MVP are:
      * ``duration`` (seconds, float)
      * ``table_processed_successfully`` or ``table_process_failed`` (value=1)

    Additional metrics can be added by registering new names; by keeping the
    payload format generic we avoid tight coupling to Datadog.
    """

    def __init__(
        self,
        table_name: str,
        labels: dict[str, Any] | None = None,
        monitoring_client: Any | None = None,
    ):
        self.table_name = table_name
        self.labels = labels or {}
        self.monitoring_client = monitoring_client
        self._success: bool | None = None

    def send_metrics(self, **kwargs) -> None:
        """Build a metric payload and send it to the monitoring client.

        The payload is intentionally flat so it can be indexed as a log entry in
        Datadog. It includes standard labels (service/env/workspace/table_name)
        and runtime information (duration, status).

        If no monitoring client is configured, this is a no-op.

        Accepted kwargs:
            duration: Optional override for the operation duration.
            success: Optional override for success status.
        """
        if not self.monitoring_client:
            logger.debug("Monitoring client not configured; skipping send")
            return

        # Use provided values if passed, otherwise fall back to stored state
        duration = kwargs.get("duration", getattr(self, "_duration", 0.0))
        success = kwargs.get("success", self._success)

        # create a DatadogMetric instance with all required fields
        metric = DatadogMetric(
            timestamp=int(time.time()),
            ddsource="databricks",
            duration=duration,
            status="success" if success else "failed",
            service=self.labels.get("service"),
            env=self.labels.get("env"),
            workspace=self.labels.get("workspace"),
            layer=self.labels.get("layer"),
            table_name=self.table_name,
        )

        try:
            self.monitoring_client.push_metrics([metric.to_json()])
        except Exception as exc:
            logger.warning(
                "Failed to push metrics for table %s: %s", self.table_name, exc
            )
            raise
