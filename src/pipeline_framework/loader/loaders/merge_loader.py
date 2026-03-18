"""
Merge loader using streaming tables and CDC flows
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
# metrics support
from utils.monitoring.operational_metric import OperationalMetric  # noqa: E402

logger = logging.getLogger(__name__)


class MergeLoader(BaseLoader):
    """Loader that uses streaming tables and CDC flows for merge operations"""

    def __init__(self, config: PipelineConfig):
        """
        Initialize merge loader

        Args:
            config: PipelineConfig object containing table settings
        """
        self.config = config

    def build_and_register(self, reader, transformer):
        """
        Build and register streaming table, view, and CDC flow for merging

        Args:
            reader: Reader instance to get data
            transformer: Optional transformer to apply
        """
        # Construct clean view name once
        view_name = f"{self.config.table}_view"
        if self.config.catalog and self.config.schema:
            full_view_name = (
                f"{self.config.catalog}.{self.config.schema}.{view_name}".replace(
                    ".", "_"
                )
            )
        else:
            full_view_name = view_name.replace(".", "_")

        try:
            # perform all pipeline registration steps within the metric context
            with OperationalMetric(
                table_name=self.config.table,
                labels=getattr(self.config, "monitoring_labels", {}),
                monitoring_client=getattr(self.config, "monitoring_client", None),
            ) as oms:
                try:
                    # First register the streaming table
                    StreamingTableBuilder.register_streaming_table(self.config)

                    # Then register a view with the processed data
                    StreamingTableBuilder.register_view(
                        self.config, reader, transformer, full_view_name
                    )

                    # Construct target table name
                    target_quarantine_table = None
                    if self.config.catalog and self.config.schema:
                        target_table = f"{self.config.catalog}.{self.config.schema}.{self.config.table}"
                        target_quarantine_table = f"{self.config.catalog}.{self.config.schema}.{self.config.table}_quarantine"
                    else:
                        target_table = self.config.table
                        target_quarantine_table = f"{self.config.table}_quarantine"
                    # Finally register AUTO CDC flow for merging/updating data
                    # The view serves as the source for the CDC flow
                    # AUTO CDC automatically detects and processes CDF from source tables
                    # CRITICAL: Always suppress deletes. Data is never destroyed in any layer.
                    StreamingTableBuilder.register_cdc_flow(
                        target=target_table,
                        source=full_view_name,
                        primary_keys=self.config.primary_keys,
                        sequence_by=self.config.sequence_by,
                        apply_as_truncates=getattr(
                            self.config, "apply_as_truncates", None
                        ),
                        apply_as_deletes="false",  # Hardcoded safety for both Bronze & Silver
                        except_column_list=getattr(
                            self.config, "except_column_list", None
                        ),
                        stored_as_scd_type=getattr(
                            self.config, "stored_as_scd_type", 1
                        ),
                    )

                    #    Quarantine target: only errored rows (error_details IS NOT NULL)
                    layer = getattr(self.config, "metadata", {}).get("layer")
                    if target_quarantine_table and layer == "silver":
                        StreamingTableBuilder.quarantine_append_flow(
                            target=target_quarantine_table,
                            source=full_view_name,
                            config=self.config,
                            condition="error_details IS NOT NULL",
                            flow_name=f"{target_quarantine_table}_quarantine_append",
                        )

                    oms.register_processed_successfully()
                except Exception:
                    oms.register_processed_failed()
                    raise
        except Exception as exc:
            logger.exception(
                f"Failed to build and register merge flow for table {self.config.table}: {exc}"
            )
            return
