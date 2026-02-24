import logging
from datetime import datetime

from pyspark.sql import Row

logger = logging.getLogger(__name__)


class DLTDebugLogger:
    """
    Lightweight debug logger that writes messages to a Delta table.
    Works when driver logs are not accessible (e.g., Serverless DLT).
    """

    def __init__(
        self,
        spark,
        table_name: str,
        enabled: bool = True,
        max_logs_per_run: int = 200,
    ):
        self.spark = spark
        self.table_name = table_name
        self.enabled = enabled
        self.max_logs_per_run = max_logs_per_run
        self._log_count = 0

    # -------------------------
    # Public log method
    # -------------------------
    def log(self, message: str, level: str = "INFO", extra: dict | None = None):
        """
        Write a debug log row to Delta table.
        """

        if not self.enabled:
            return

        if self._log_count >= self.max_logs_per_run:
            return

        try:
            payload = {
                "timestamp": datetime.utcnow().isoformat(),
                "level": level,
                "message": message,
            }

            if extra:
                payload.update(extra)

            df = self.spark.createDataFrame([Row(**payload)])

            (
                df.write
                .format("delta")
                .mode("append")
                .saveAsTable(self.table_name)
            )

            self._log_count += 1

        except Exception as e:
            # fallback to normal logging so we don't break pipeline
            logger.warning(f"Debug logger failed: {e}")
