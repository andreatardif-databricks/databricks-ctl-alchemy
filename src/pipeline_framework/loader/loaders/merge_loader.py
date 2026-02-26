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
    Robust UC-safe table existence check for DLT:
      - Normalizes and validates the fully qualified table name (FQTN)
      - For 3-part names: uses SHOW TABLES (most reliable in UC)
      - Raises exceptions on failure so caller can handle/debug
    """
    if not fqtn or not fqtn.strip():
        raise ValueError("Invalid FQTN: empty or whitespace-only string")

    fqtn = fqtn.strip()
    # parts = [p.strip() for p in fqtn.split(".") if p.strip()]

    if fqtn:
        # catalog, schema, table = parts
        # # Validate identifiers to prevent SQL injection
        # for identifier in [catalog, schema, table]:
        #     if not all(c.isalnum() or c in '_-' for c in identifier):
        #         raise ValueError(f"Invalid identifier format in FQTN: {fqtn}")

        # Note: For quarantine tables, always check in silver catalog (not input catalog which may be bronze)
        silver_catalog = "ctl_external_contractors_v4c_silver"
        schema = "system"
        table = fqtn
        logger.info(
            f"Checking quarantine table: catalog={silver_catalog}, schema={schema}, table={table}"
        )

        # SHOW TABLES is most reliable for UC tables
        try:
            rows = spark.sql(
                f"SHOW TABLES IN {silver_catalog}.{schema} LIKE '{table}'"
            ).collect()
            exists = len(rows) > 0
            logger.info(f"SHOW TABLES result for {fqtn}: exists={exists}")
            return exists
        except Exception as show_tables_error:
            logger.warning(
                f"SHOW TABLES check failed for {fqtn}: {str(show_tables_error)}"
            )
            # Fallback to DESCRIBE TABLE with silver catalog
            try:
                silver_fqtn = f"{silver_catalog}.{schema}.{table}"
                spark.sql(f"DESCRIBE TABLE {silver_fqtn}").limit(1).collect()
                logger.info(f"Quarantine table found via DESCRIBE: {silver_fqtn}")
                return True
            except Exception as describe_error:
                error_msg = f"Quarantine table check failed for {fqtn}. SHOW TABLES error: {str(show_tables_error)}. DESCRIBE error: {str(describe_error)}"
                logger.error(error_msg)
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

        # Construct target table name and generic quarantine table
        if self.config.catalog and self.config.schema:
            target_table = (
                f"{self.config.catalog}.{self.config.schema}.{self.config.table}"
            )
            # Use generic quarantine table in system schema
            generic_quarantine_table = (
                f"{self.config.catalog}.system.quarantine_records"
            )
        else:
            target_table = self.config.table
            generic_quarantine_table = "system.quarantine_records"

        layer = getattr(self.config, "metadata", {}).get("layer")

        # First register the streaming table
        StreamingTableBuilder.register_streaming_table(self.config)

        # Check if generic quarantine table exists (only for bronze layer)
        generic_quarantine_exists = False
        if layer == "bronze" and generic_quarantine_table:
            logger.info(
                f"Checking generic quarantine table: {generic_quarantine_table}"
            )
            # For generic table, we assume it exists or will be created by pipeline_entry
            # In a real implementation, you might want to check if it exists
            generic_quarantine_exists = True  # Assume it exists for now

        # Register quarantine replay flow for bronze layer (reads from generic quarantine table)
        if layer != "silver" and generic_quarantine_exists:
            quarantine_df = self.config.spark.table(
                "ctl_external_contractors_v4c_silver.system.quarantine_records"
            )
            filtered_df = quarantine_df.filter(
                (quarantine_df["source_table"] == self.config.table)
                & (quarantine_df["recovery_status"] == "ready")
            )
            if not filtered_df.isEmpty():
                # Register quarantine ready view
                full_replay_view_name = f"{self.config.table}_quarantine_ready_view"
                StreamingTableBuilder.register_quarantine_ready_view(
                    config=self.config,
                    transformer=transformer,
                    view_name=full_replay_view_name,
                    # q_table_override=generic_quarantine_table,
                )

                StreamingTableBuilder.register_cdc_flow(
                    target=target_table,
                    source=full_replay_view_name,
                    primary_keys=self.config.primary_keys,
                    sequence_by=["last_modified_time"],
                    flow_name=f"{self.config.table}_replay_flow",
                    layer="bronze",
                )

        # Then register a view with the processed data
        StreamingTableBuilder.register_view(
            self.config, reader, transformer, full_view_name
        )

        # Finally register CDC flow for merging/updating data
        # The view serves as the source for the CDC flow
        if layer == "silver":
            StreamingTableBuilder.register_cdc_flow(
                target=target_table,
                source=full_view_name,
                primary_keys=self.config.primary_keys,
                sequence_by=["last_modified_time"],
            )
        else:
            StreamingTableBuilder.register_cdc_flow(
                target=target_table,
                source=full_view_name,
                primary_keys=self.config.primary_keys,
                sequence_by=["last_modified_time"],
                layer="bronze",
            )

        #    Quarantine target: only errored rows (error_details IS NOT NULL) to generic table
        if generic_quarantine_table and layer == "silver":
            StreamingTableBuilder.quarantine_merge_flow(
                generic_quarantine_table=generic_quarantine_table,
                source=full_view_name,
                config=self.config,
                condition="error_details IS NOT NULL",
                flow_name=f"quarantine_merge_{self.config.table}",
            )

            # Build replay view (READY → drop q-cols → transformer)
            # replay_view_name = f"{self.config.table}_quarantine_ready_view"
            # if self.config.catalog and self.config.schema:
            #     full_replay_view_name = f"{self.config.catalog}.{self.config.schema}.{replay_view_name}".replace(
            #         ".", "_"
            #     )
            # else:
            #     full_replay_view_name = replay_view_name.replace(".", "_")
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

            # StreamingTableBuilder.register_quarantine_ready_view(
            #     config=self.config,
            #     transformer=transformer,
            #     view_name=full_replay_view_name,
            # )

            # StreamingTableBuilder.register_cdc_flow(
            #     target=target_table,
            #     source=full_replay_view_name,
            #     primary_keys=self.config.primary_keys,
            #     # Crucial: This ensures if Quarantine data is older than current Silver data,
            #     # Silver data wins. If Quarantine is newer, it overwrites.
            #     sequence_by=["last_modified_time"],
            #     flow_name=f"{self.config.table}_replay_flow",  # Give it a unique name
            # )
