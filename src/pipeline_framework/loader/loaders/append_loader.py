"""
Append loader using streaming tables for append operations
"""

import logging
import os
import sys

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

    def build_and_register(self, reader, transformer):
        """
        Build and register streaming table with append flow

        Args:
            reader: Reader instance to get data
            transformer: Optional transformer to apply
        """
        try:
            # wrap the registration in an OperationalMetric to capture duration and
            # success/failure; callers may optionally register record counts.
            with OperationalMetric(
                table_name=self.config.table,
                labels=getattr(self.config, "monitoring_labels", {}),
                monitoring_client=getattr(self.config, "monitoring_client", None),
            ) as oms:
                try:
                    # First register the streaming table
                    StreamingTableBuilder.register_streaming_table(self.config)

                    # Then build append flow to it
                    StreamingTableBuilder.build_append_flow(
                        self.config, reader, transformer
                    )

                    oms.register_processed_successfully()
                except Exception:
                    oms.register_processed_failed()
                    raise
        except Exception as exc:
            logger.exception(
                f"Failed to build and register append flow for table {self.config.table}: {exc}"
            )
            return
