"""
Merge loader using streaming tables and CDC flows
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
# metrics support
from utils.delta_utils import is_table_exist  # noqa: E402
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

    def build_and_register(self, reader, transformer, hist_reader=None):
        """
        Build and register streaming table, view, and CDC flow for merging

        Args:
            reader: Reader instance to get data
            transformer: Optional transformer to apply
            hist_reader: Optional history reader for initial parquet load
        """
        layer = getattr(self.config, "metadata", {}).get("layer")
        # Construct clean view name once
        view_name = f"{self.config.table}_view"
        if (
            self.config.source_catalog
            and self.config.source_schema
            and layer == "silver"
        ):
            full_view_name = f"{self.config.source_catalog}.{self.config.source_schema}.{view_name}".replace(
                ".", "_"
            )
        else:
            full_view_name = view_name.replace(".", "_")

        start_time = time.time()
        metric_table_name = f"{self.config.target_catalog}.{self.config.target_schema}.{self.config.table}"
        oms = OperationalMetric(
            table_name=metric_table_name,
            labels=getattr(self.config, "monitoring_labels", {}),
            monitoring_client=getattr(self.config, "monitoring_client", None),
        )
        success = False

        # Initialize reprocessing flag variables to avoid unbound local errors
        reprocessing_staging_exists = False
        reprocessing_staging_table = None

        try:
            # First register the streaming table
            StreamingTableBuilder.register_streaming_table(self.config)

            # Construct target table name and optional quarantine table for silver layer
            if (
                self.config.target_catalog
                and self.config.target_schema
                and layer == "silver"
            ):
                target_table = f"{self.config.target_catalog}.{self.config.target_schema}.{self.config.table}"
                target_quarantine_table = f"{self.config.target_catalog}.{self.config.target_schema}.{self.config.table}_quarantine"
            else:
                target_table = self.config.table
                target_quarantine_table = f"{self.config.table}_quarantine"

            if layer != "silver":
                # Check if reprocessing staging table exists (critical for replay flow setup)
                reprocessing_staging_exists = False

                if self.config.target_catalog and self.config.target_schema:
                    reprocessing_staging_table = (
                        f"{self.config.target_catalog}.system.reprocessing_records"
                    )
                else:
                    reprocessing_staging_table = "reprocessing_records"

                if reprocessing_staging_table:
                    logger.info(
                        f"Attempting to check reprocessing staging table: {reprocessing_staging_table}"
                    )
                    reprocessing_staging_exists = is_table_exist(
                        spark=self.config.spark,
                        table_full_name=reprocessing_staging_table,
                    )
                    logger.info(
                        f"Quarantine table existence check for {reprocessing_staging_table}: {reprocessing_staging_exists}"
                    )

                # Register reprocessing replay flow only if table exists
                if reprocessing_staging_exists:
                    reprocessing_df = self.config.spark.table(
                        reprocessing_staging_table
                    )
                    filtered_df = reprocessing_df.filter(
                        reprocessing_df["source_table"] == self.config.table
                    )
                    if not filtered_df.isEmpty():
                        # Register reprocessing ready view
                        full_replay_view_name = (
                            f"{self.config.table}_reprocessing_ready_view"
                        )
                        StreamingTableBuilder.register_reprocessing_ready_view(
                            config=self.config,
                            transformer=transformer,
                            view_name=full_replay_view_name,
                            reprocessing_table_override=reprocessing_staging_table,
                        )
                        StreamingTableBuilder.register_cdc_flow(
                            target=target_table,
                            source=full_replay_view_name,
                            primary_keys=self.config.primary_keys,
                            sequence_by=["last_modified_time"]
                            + self.config.sequence_by,
                            flow_name=f"{self.config.table}_replay_flow",
                            layer="bronze",
                        )

            # Then register a view with the processed data
            StreamingTableBuilder.register_view(
                self.config, reader, transformer, full_view_name
            )

            # Finally register AUTO CDC flow for merging/updating data
            # The view serves as the source for the CDC flow
            # AUTO CDC automatically detects and processes CDF from source tables
            # CRITICAL: Always suppress deletes. Data is never destroyed in any layer.
            if layer == "silver":
                StreamingTableBuilder.register_cdc_flow(
                    target=target_table,
                    source=full_view_name,
                    primary_keys=self.config.primary_keys,
                    sequence_by=["last_modified_time"] + self.config.sequence_by,
                    apply_as_truncates=getattr(self.config, "apply_as_truncates", None),
                    apply_as_deletes="false",  # Hardcoded safety for both Bronze & Silver
                    except_column_list=getattr(self.config, "except_column_list", None),
                    stored_as_scd_type=getattr(self.config, "stored_as_scd_type", 1),
                )
            else:
                StreamingTableBuilder.register_cdc_flow(
                    target=target_table,
                    source=full_view_name,
                    primary_keys=self.config.primary_keys,
                    sequence_by=["last_modified_time"] + self.config.sequence_by,
                    layer="bronze",
                    apply_as_truncates=getattr(self.config, "apply_as_truncates", None),
                    apply_as_deletes="false",  # Hardcoded safety for both Bronze & Silver
                    except_column_list=getattr(self.config, "except_column_list", None),
                    stored_as_scd_type=getattr(self.config, "stored_as_scd_type", 1),
                )

            #  Quarantine target: only errored rows (error_details IS NOT NULL)
            if target_quarantine_table and layer == "silver":
                StreamingTableBuilder.quarantine_merge_flow(
                    target=target_quarantine_table,
                    source=full_view_name,
                    config=self.config,
                    condition="error_details IS NOT NULL",
                    flow_name=f"{target_quarantine_table}_quarantine_merge",
                )

            # History (initial load) CDC flow — bronze only
            # Registers a separate view + apply_changes flow pointing at the same
            # target table as the incremental CDC flow. DLT merges both by primary
            # key, so history and incremental data coexist without duplicates.
            if layer != "silver" and hist_reader is not None:
                hist_view_name = f"{self.config.table}_history_view"
                StreamingTableBuilder.register_view(
                    self.config,
                    hist_reader,
                    view_name=hist_view_name,
                )
                StreamingTableBuilder.register_cdc_flow(
                    target=target_table,
                    source=hist_view_name,
                    primary_keys=self.config.primary_keys,
                    sequence_by=["last_modified_time"] + self.config.sequence_by,
                    layer="bronze",
                    apply_as_deletes="false",
                    except_column_list=getattr(self.config, "except_column_list", None),
                    stored_as_scd_type=getattr(self.config, "stored_as_scd_type", 1),
                    flow_name=f"{self.config.table}_history_cdc_flow",
                    once=True,
                )
                logger.info(
                    "Registered history CDC flow for table %s",
                    self.config.table,
                )

            success = True
        except Exception as exc:
            logger.exception(
                "Failed to build and register merge flow for table %s: %s",
                self.config.table,
                exc,
            )
            raise
        finally:
            duration = time.time() - start_time
            oms.send_metrics(duration=duration, success=success)
