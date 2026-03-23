"""
Merge loader using streaming tables and CDC flows
"""

import logging

from config.pipeline_config import PipelineConfig
from delta.tables import DeltaTable
from loader.base_loader import BaseLoader
from loader.streaming_table_builder import StreamingTableBuilder

from utils.delta_utils import is_table_exist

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
            quarantine_name: Name of the quarantine table
        """
        layer = getattr(self.config, "metadata", {}).get("layer")
        # Construct clean view name once
        view_name = f"{self.config.table}_view"
        if self.config.catalog and self.config.schema and layer == "silver":
            full_view_name = (
                f"{self.config.catalog}.{self.config.schema}.{view_name}".replace(
                    ".", "_"
                )
            )
        else:
            full_view_name = view_name.replace(".", "_")

        # Construct target table name
        target_quarantine_table = None
        if self.config.catalog and self.config.schema and layer == "silver":
            target_table = (
                f"{self.config.catalog}.{self.config.schema}.{self.config.table}"
            )
            target_quarantine_table = f"{self.config.catalog}.{self.config.schema}.{self.config.table}_quarantine"
        else:
            target_table = self.config.table
            target_quarantine_table = f"{self.config.table}_quarantine"

        # First register the streaming table
        StreamingTableBuilder.register_streaming_table(self.config)

        if layer != "silver":
            # Check if reprocessing staging table exists (critical for replay flow setup)
            reprocessing_staging_exists = False

            if self.config.catalog and self.config.schema:
                reprocessing_staging_table = (
                    f"{self.config.catalog}.commons.reprocessing_records"
                )
            else:
                reprocessing_staging_table = "reprocessing_records"

            if reprocessing_staging_table:
                logger.info(
                    f"Attempting to check reprocessing staging table: {reprocessing_staging_table}"
                )
                reprocessing_staging_exists = is_table_exist(
                    spark=self.config.spark, table_full_name=reprocessing_staging_table
                )
                logger.info(
                    f"Quarantine table existence check for {reprocessing_staging_table}: {reprocessing_staging_exists}"
                )

            # Register reprocessing replay flow only if table exists
            if reprocessing_staging_exists:
                reprocessing_df = DeltaTable.forName(
                    self.config.spark, reprocessing_staging_table
                ).toDF()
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
                        sequence_by=["last_modified_time"] + self.config.sequence_by,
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

        #    Quarantine target: only errored rows (error_details IS NOT NULL)
        layer = getattr(self.config, "metadata", {}).get("layer")
        if target_quarantine_table and layer == "silver":
            StreamingTableBuilder.quarantine_merge_flow(
                target=target_quarantine_table,
                source=full_view_name,
                config=self.config,
                condition="error_details IS NOT NULL",
                flow_name=f"{target_quarantine_table}_quarantine_merge",
            )
