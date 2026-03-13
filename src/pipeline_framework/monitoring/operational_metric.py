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
        self._started_at: float | None = None
        self._success: bool | None = None

    def __enter__(self) -> "OperationalMetric":
        self._started_at = time.time()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        duration = 0.0
        if self._started_at is not None:
            duration = time.time() - self._started_at
        # determine status
        if exc_type:
            self._success = False
        elif self._success is None:
            self._success = True
        # save computed duration
        self._duration = duration
        # do not send here; caller will invoke send_metrics()

    def _build_tags(self) -> list[str]:
        tags = []
        # standard tags from labels dict
        for k, v in self.labels.items():
            tags.append(f"{k}:{v}")
        # always include table_name tag
        tags.append(f"table_name:{self.table_name}")
        return tags

    def register_processed_successfully(self) -> None:
        """Mark the table run as successful."""
        self._success = True

    def register_processed_failed(self) -> None:
        """Mark the table run as failed."""
        self._success = False

    def register_duration(self, seconds: float) -> None:
        """Duration will be calculated automatically in __exit__; method
        exists for clarity but not strictly required."""
        # callers don't need to call this directly anymore
        pass

    def send_metrics(self) -> None:
        """Construct single log entry and send via monitoring client.

        Entry schema:
        {
            "timestamp": <epoch>,
            "ddsource": "databricks",
            "service": <labels.service>,
            "env": <labels.env>,
            "workspace": <labels.workspace>,
            "records_written": <int>,
            "duration": <float>,
            "status": "success"|"failed"
        }

        If the client is not configured or not available this method will simply
        log a debug message and return.
        """
        if not self.monitoring_client:
            logger.debug("Monitoring client not configured; skipping send")
            return

        # create a DatadogMetric instance with all required fields
        metric = DatadogMetric(
            timestamp=int(time.time()),
            ddsource="databricks",
            duration=getattr(self, "_duration", 0.0),
            status="success" if self._success else "failed",
            service=self.labels.get("service"),
            env=self.labels.get("env"),
            workspace=self.labels.get("workspace"),
            table_name=self.table_name,
        )

        try:
            self.monitoring_client.push_metrics([metric.to_json()])
        except Exception as exc:
            logger.warning(
                "Failed to push metrics for table %s: %s", self.table_name, exc
            )
            raise
