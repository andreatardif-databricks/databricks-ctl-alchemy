from dataclasses import dataclass


@dataclass
class DatadogMetric:
    """Log entry structure used by the operational monitoring framework.

    Metrics are represented as flat JSON objects to be delivered to the
    Datadog log intake API.  Using a dataclass gives us type hints and
    easy serialization.

    Fields correspond to the final payload keys; any ``None`` value is omitted
    during serialization.
    """

    timestamp: int
    ddsource: str = "databricks"
    service: str | None = None
    env: str | None = None
    workspace: str | None = None
    layer: str | None = None
    table_name: str | None = None
    duration: float = 0.0
    status: str = "success"

    def to_json(self) -> dict:
        """Return a dictionary suitable for JSON encoding.

        ``None`` values are not included in the result.
        """
        base = {
            "timestamp": self.timestamp,
            "ddsource": self.ddsource,
            "duration": self.duration,
            "status": self.status,
        }
        if self.service is not None:
            base["service"] = self.service
        if self.env is not None:
            base["env"] = self.env
        if self.workspace is not None:
            base["workspace"] = self.workspace
        if self.layer is not None:
            base["layer"] = self.layer
        if self.table_name is not None:
            base["table_name"] = self.table_name
        return base
