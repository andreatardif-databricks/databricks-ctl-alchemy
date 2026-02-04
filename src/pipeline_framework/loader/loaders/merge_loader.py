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

        # First register the streaming table
        StreamingTableBuilder.register_streaming_table(self.config)

        # Then register a view with the processed data
        StreamingTableBuilder.register_view(
            self.config, reader, transformer, full_view_name
        )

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

        # Finally register CDC flow for merging/updating data
        # The view serves as the source for the CDC flow
        StreamingTableBuilder.register_cdc_flow(
            target=target_table,
            source=full_view_name,
            primary_keys=self.config.primary_keys,
            sequence_by=["last_modified_time"],
        )

        #    Quarantine target: only errored rows (error_details IS NOT NULL)
        layer = getattr(self.config, "metadata", {}).get("layer")
        if target_q_table and layer == "silver":
            StreamingTableBuilder.quarantine_append_flow(
                target=target_q_table,
                source=full_view_name,
                config=self.config,
                condition="error_details IS NOT NULL",
                flow_name=f"{target_q_table}_quarantine_append",
            )

            # Build replay view (READY → drop q-cols → transformer)
            replay_view_name = f"{self.config.table}_quarantine_ready_view"
            if self.config.catalog and self.config.schema:
                full_replay_view_name = f"{self.config.catalog}.{self.config.schema}.{replay_view_name}".replace(
                    ".", "_"
                )
            else:
                full_replay_view_name = replay_view_name.replace(".", "_")
            # spark = SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()
            # missing_reasons = []
            # if not _table_exists_sql(spark, target_table):
            #     missing_reasons.append(f"target table {target_table}")
            # if not _table_exists_sql(spark, target_q_table):
            #     missing_reasons.append(f"quarantine table {target_q_table}")
            # # if not _view_exists_sql(spark, full_view_name):
            # #     missing_reasons.append(f"source processed view {full_view_name}")

            # if missing_reasons:
            #     logger.info(
            #         "Skipping quarantine replay setup this run; missing: %s",
            #         ", ".join(missing_reasons),
            #     )
            #     return

            StreamingTableBuilder.register_quarantine_ready_view(
                config=self.config,
                transformer=transformer,
                view_name=full_replay_view_name,
            )

            StreamingTableBuilder.register_cdc_flow(
                target=target_table,
                source=full_replay_view_name,
                primary_keys=self.config.primary_keys,
                # Crucial: This ensures if Quarantine data is older than current Silver data,
                # Silver data wins. If Quarantine is newer, it overwrites.
                sequence_by=["last_modified_time"],
                flow_name=f"{self.config.table}_replay_flow",  # Give it a unique name
            )
            # # Use CONTROLLED MERGE instead of generic CDC for the replay path
            # if self.config.catalog and self.config.schema:
            #     target_table = (
            #         f"{self.config.catalog}.{self.config.schema}.{self.config.table}"
            #     )
            #     target_q_table = f"{self.config.catalog}.{self.config.schema}.{self.config.table}_quarantine"
            # else:
            #     target_table = self.config.table
            #     target_q_table = f"{self.config.table}_quarantine"

            # StreamingTableBuilder.register_controlled_replay_merge_flow(
            #     config=self.config,
            #     replay_view_name=full_replay_view_name,
            #     target_table=target_table,
            #     quarantine_table=target_q_table,
            #     primary_keys=self.config.primary_keys,
            #     last_modified_col="last_modified_time",  # adjust if different
            #     quarantine_time_col="quarantined_at",  # must exist in quarantine
            #     prev_exist_flag_col=None,  # set if you record this
            #     flow_name=f"{self.config.table}_controlled_replay_merge",
            #     exclude_from_target=[
            #         "status",
            #         "error_details",
            #         "quarantined_at",
            #         "reprocessed_at",
            #         "conflicted_at",
            #         "conflict_reason",
            #     ],
            # )
