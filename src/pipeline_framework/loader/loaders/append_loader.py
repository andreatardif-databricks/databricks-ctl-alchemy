"""
Append loader using streaming tables for append operations
"""

import logging
import os
import sys
import time

from config.pipeline_config import PipelineConfig
from loader.base_loader import BaseLoader
from loader.streaming_table_builder import StreamingTableBuilder

# Ensure local `utils` package is importable (e.g. when running from an isolated path)
src_path = os.path.abspath(os.path.join(os.path.dirname(__file__), "../../.."))
if src_path not in sys.path:
    sys.path.insert(0, src_path)
# import here to avoid circular dependency at package import time
from utils.monitoring.operational_metric import OperationalMetric  # noqa: E402

logger = logging.getLogger(__name__)


class AppendLoader(BaseLoader):
    """Loader that uses streaming tables for append operations"""

    def __init__(self, config: PipelineConfig):
        """
        Initialize append loader

        Args:
            config: PipelineConfig object containing table settings
        """
        self.config = config

    def build_and_register(self, reader, transformer, hist_reader=None):
        """
        Build and register streaming table with append flow

        Args:
            reader: Reader instance to get data
            transformer: Optional transformer to apply
            hist_reader: Optional history reader for initial parquet load
        """
        start_time = time.time()
        metric_table_name = f"{self.config.target_catalog}.{self.config.target_schema}.{self.config.table}"
        oms = OperationalMetric(
            table_name=metric_table_name,
            labels=getattr(self.config, "monitoring_labels", {}),
            monitoring_client=getattr(self.config, "monitoring_client", None),
        )
        success = False
        try:
            # First register the streaming table
            StreamingTableBuilder.register_streaming_table(self.config)

            # Then build append flow to it
            StreamingTableBuilder.build_append_flow(self.config, reader, transformer)

            # History (initial load) append flow
            # Registers a separate view + append flow pointing at the same target table.
            if hist_reader is not None:
                hist_view_name = f"{self.config.table}_history_view"
                StreamingTableBuilder.register_view(
                    self.config,
                    hist_reader,
                    view_name=hist_view_name,
                )
                StreamingTableBuilder.build_append_flow(
                    config=self.config,
                    reader=hist_reader,
                    flow_name=f"{self.config.table}_history_flow",
                    once=True,
                )
                logger.info(
                    "Registered history append flow for table %s",
                    self.config.table,
                )

            success = True
        except Exception as exc:
            logger.exception(
                "Failed to build and register append flow for table %s: %s",
                self.config.table,
                exc,
            )
            raise
        finally:
            duration = time.time() - start_time
            oms.send_metrics(duration=duration, success=success)
