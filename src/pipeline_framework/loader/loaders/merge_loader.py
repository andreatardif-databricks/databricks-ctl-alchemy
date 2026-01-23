"""
Merge loader using streaming tables and CDC flows
"""

from config.pipeline_config import PipelineConfig
from loader.base_loader import BaseLoader
from loader.streaming_table_builder import StreamingTableBuilder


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
        # Construct clean view names (underscored for TEMP VIEW compatibility)
        view_name = f"{self.config.table}_view"
        if self.config.catalog and self.config.schema:
            full_view_name = (
                f"{self.config.catalog}.{self.config.schema}.{view_name}".replace(
                    ".", "_"
                )
            )
        else:
            full_view_name = view_name.replace(".", "_")

        # 1) Register streaming table
        StreamingTableBuilder.register_streaming_table(self.config)

        # 2) Register clean view
        StreamingTableBuilder.register_view(
            self.config, reader, transformer, full_view_name
        )

        # 3) Build target table names
        target_q_table = None
        if self.config.catalog and self.config.schema:
            target_table = (
                f"{self.config.catalog}.{self.config.schema}.{self.config.table}"
            )
            target_q_table = f"{self.config.catalog}.{self.config.schema}.{self.config.table}_quarantine"
        else:
            target_table = self.config.table
            target_q_table = f"{self.config.table}_quarantine"

        # target_q_table = None
        # if self.config.enable_quarantine:
        #     if self.config.catalog and self.config.schema:
        #         target_q_table = f"{self.config.catalog}.{self.config.schema}.{self.config.quarantine_table}"
        #     else:
        #         target_q_table = self.config.quarantine_table

        # 4) Register CDC flows
        #    Normal target: only good rows (error_details IS NULL)
        StreamingTableBuilder.register_cdc_flow(
            target=target_table,
            source=full_view_name,
            primary_keys=self.config.primary_keys,
            sequence_by=self.config.sequence_by,
        )

        #    Quarantine target: only errored rows (error_details IS NOT NULL)
        if target_q_table:
            StreamingTableBuilder.quarantine_append_flow(
                target=target_q_table,
                source=full_view_name,
                config=self.config,
                condition="error_details IS NOT NULL",
                flow_name=f"{target_q_table}_quarantine_append",
            )
