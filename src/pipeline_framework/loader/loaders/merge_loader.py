"""
Merge loader using streaming tables and CDC flows
"""

import logging

from config.pipeline_config import PipelineConfig
from loader.base_loader import BaseLoader
from loader.streaming_table_builder import StreamingTableBuilder
from pyspark.sql import SparkSession

logger = logging.getLogger(__name__)


def _table_exists_sql(spark: SparkSession, fqtn: str) -> bool:
    """
    UC-safe, SQL-only table existence check usable in DLT:
      - For 3-part names, uses: SHOW TABLES IN <catalog>.<schema> LIKE '<table>'
      - For other cases, falls back to DESCRIBE TABLE (and traps errors).
    """
    try:
        parts = fqtn.split(".")
        if len(parts) == 3:
            catalog, schema, table = parts
            rows = spark.sql(
                f"SHOW TABLES IN {catalog}.{schema} LIKE '{table}'"
            ).collect()
            return len(rows) > 0
        spark.sql(f"DESCRIBE TABLE {fqtn}").limit(1).collect()
        return True
    except Exception:
        return False


class MergeLoader(BaseLoader):
    """Loader that uses streaming tables and CDC flows for merge operations"""

    def __init__(self, config: PipelineConfig):
        """
        Initialize merge loader

        Args:
            config: PipelineConfig object containing table settings
        """
        self.config = config
        self.first_run = (
            True  # Flag to indicate if this is the first run of the pipeline
        )

    def build_and_register(self, reader, transformer, quarantine_name):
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

            # Construct target table name
        target_q_table = None
        if self.config.catalog and self.config.schema:
            target_table = (
                f"{self.config.catalog}.{self.config.schema}.{self.config.table}"
            )
            target_q_table = f"{self.config.catalog}.{self.config.schema}.{self.config.table}_quarantine"
        else:
            target_table = self.config.table
            target_q_table = f"{self.config.table}_quarantine"

        #    Quarantine target: only errored rows (error_details IS NOT NULL)
        layer = getattr(self.config, "metadata", {}).get("layer")

        # First register the streaming table
        StreamingTableBuilder.register_streaming_table(self.config)

        full_replay_view_name = None

        if layer == "silver":
            # Register quarantine ready view
            full_replay_view_name = f"{self.config.table}_quarantine_ready_view"
            StreamingTableBuilder.register_quarantine_ready_view(
                config=self.config,
                transformer=transformer,
                view_name=full_replay_view_name,
                target_q_table=target_q_table,
            )

        # Then register a view with the processed data
        StreamingTableBuilder.register_view(
            self.config, reader, transformer, full_view_name, full_replay_view_name
        )

        # Finally register CDC flow for merging/updating data
        StreamingTableBuilder.register_cdc_flow(
            target=target_table,
            source=full_view_name,
            primary_keys=self.config.primary_keys,
            sequence_by=self.config.sequence_by,
        )

        if target_q_table and layer == "silver":
            StreamingTableBuilder.quarantine_merge_flow(
                target=f"{target_q_table}",
                source=full_view_name,
                config=self.config,
                condition="error_details IS NOT NULL",
                flow_name=f"{target_q_table}_quarantine_append",
            )
