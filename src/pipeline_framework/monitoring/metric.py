import time
from dataclasses import dataclass


@dataclass
class DatadogMetric:
    """Lightweight representation of a single Datadog metric point.

    This is tailored for the Datadog v2 `series` API; the helper method
    ``to_json`` produces a dictionary suitable for inclusion in the
    payload that the API expects.

    Attributes:
        name: metric name (e.g. "records_written").
        value: numeric value for the metric.
        tags: list of tag strings in the form "key:value".
        timestamp: Unix epoch seconds for the point.  If not supplied, the
            current time will be used when serializing.
    """

    name: str
    value: float
    tags: list[str]
    timestamp: float | None = None

    def to_json(self) -> dict:
        """Return representation suitable for Datadog v2 series API.

        The API expects a payload such as::

            {"metric": "my.metric", "points": [[ts, value]], "tags": [...]}

        """
        ts = self.timestamp if self.timestamp is not None else int(time.time())
        return {"metric": self.name, "points": [[ts, self.value]], "tags": self.tags}
