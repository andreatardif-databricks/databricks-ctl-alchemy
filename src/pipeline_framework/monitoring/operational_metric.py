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
      * ``records_written`` (numeric)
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
        self.metrics: list[DatadogMetric] = []
        self._started_at: float | None = None
        self._success: bool | None = None

    def __enter__(self) -> "OperationalMetric":
        self._started_at = time.time()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        duration = 0.0
        if self._started_at is not None:
            duration = time.time() - self._started_at
        self.register_duration(duration)
        if exc_type:
            # failure already recorded by caller if they wished, but ensure metric
            self.register_processed_failed()
        elif self._success is None:
            # if caller never called success/failed explicitly assume success
            self.register_processed_successfully()
        # do not send here; leave it to caller to avoid double-sends

    def _build_tags(self) -> list[str]:
        tags = []
        # standard tags from labels dict
        for k, v in self.labels.items():
            tags.append(f"{k}:{v}")
        # always include table_name tag
        tags.append(f"table_name:{self.table_name}")
        return tags

    def register_records_written(self, count: int) -> None:
        self.metrics.append(
            DatadogMetric("records_written", float(count), tags=self._build_tags())
        )

    def register_processed_successfully(self) -> None:
        self._success = True
        self.metrics.append(
            DatadogMetric("table_processed_successfully", 1.0, tags=self._build_tags())
        )

    def register_processed_failed(self) -> None:
        self._success = False
        self.metrics.append(
            DatadogMetric("table_process_failed", 1.0, tags=self._build_tags())
        )

    def register_duration(self, seconds: float) -> None:
        self.metrics.append(DatadogMetric("duration", seconds, tags=self._build_tags()))

    def send_metrics(self) -> None:
        """Batch-push all collected metrics and clear the buffer.

        If no monitoring client is configured the call is a no-op.  Any exception
        thrown by the client is propagated, allowing the caller to detect and
        react to Datadog connectivity/authorization issues.
        """
        if not self.monitoring_client:
            logger.debug("Monitoring client not configured; skipping send")
            return
        try:
            self.monitoring_client.push_metrics(self.metrics)
        except Exception as exc:
            logger.warning(
                "Failed to push metrics for table %s: %s", self.table_name, exc
            )
            raise
        finally:
            # clear regardless of outcome so subsequent runs start clean
            self.metrics = []
