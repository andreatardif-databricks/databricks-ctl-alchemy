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
    parts = [p.strip() for p in fqtn.split(".") if p.strip()]

    if not parts:
        return False

    if len(parts) == 3:
        catalog, schema, table = parts
        schema_str = f" IN {catalog}.{schema}"
        identifiers = [catalog, schema, table]
    elif len(parts) == 2:
        schema, table = parts
        schema_str = f" IN {schema}"
        identifiers = [schema, table]
    else:
        table = parts[0]
        schema_str = ""
        identifiers = [table]

    # Validate identifiers to prevent SQL injection
    for identifier in identifiers:
        if not all(c.isalnum() or c in "_-" for c in identifier):
            raise ValueError(f"Invalid identifier format in FQTN: {fqtn}")

    # SHOW TABLES is most reliable for UC tables
    try:
        query = f"SHOW TABLES{schema_str} LIKE '{table}'"
        rows = spark.sql(query).collect()
        exists = len(rows) > 0
        logger.info(f"SHOW TABLES result for {fqtn}: exists={exists}")
        return exists
    except Exception as show_tables_error:
        logger.warning(
            f"SHOW TABLES check failed for {fqtn}: {str(show_tables_error)}. Query: {query}"
        )
        # Fallback to DESCRIBE TABLE
        try:
            spark.sql(f"DESCRIBE TABLE {fqtn}").limit(1).collect()
            logger.info(f"Quarantine table found via DESCRIBE: {fqtn}")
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

        # spark = SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()

        # First register the streaming table
        StreamingTableBuilder.register_streaming_table(self.config)

        if layer != "silver":
            # Check if quarantine table exists (critical for replay flow setup)
            reprocessing_staging_exists = False

            if self.config.catalog and self.config.schema:
                reprocessing_staging_table = (
                    f"{self.config.catalog}.system.reprocessing_records"
                )
            else:
                reprocessing_staging_table = "reprocessing_records"

            if reprocessing_staging_table:
                logger.info(
                    f"Attempting to check reprocessing staging table: {reprocessing_staging_table}"
                )
                reprocessing_staging_exists = _table_exists_sql(
                    self.config.spark, reprocessing_staging_table
                )
                logger.info(
                    f"Quarantine table existence check for {reprocessing_staging_table}: {reprocessing_staging_exists}"
                )

            # Register quarantine replay flow only if table exists
            if reprocessing_staging_exists:
                reprocessing_df = self.config.spark.table(
                    f"{self.config.catalog}.system.reprocessing_records"
                )
                filtered_df = reprocessing_df.filter(
                    reprocessing_df["source_table"] == self.config.table
                )
                if not filtered_df.isEmpty():
                    # Register quarantine ready view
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

        # Finally register AUTO CDC flow for merging/updating data
        # The view serves as the source for the CDC flow
        # AUTO CDC automatically detects and processes CDF from source tables
        # CRITICAL: Always suppress deletes. Data is never destroyed in any layer.
        # StreamingTableBuilder.register_cdc_flow(
        #     target=target_table,
        #     source=full_view_name,
        #     primary_keys=self.config.primary_keys,
        #     sequence_by=self.config.sequence_by,
        #     apply_as_truncates=getattr(self.config, "apply_as_truncates", None),
        #     apply_as_deletes="false",  # Hardcoded safety for both Bronze & Silver
        #     except_column_list=getattr(self.config, "except_column_list", None),
        #     stored_as_scd_type=getattr(self.config, "stored_as_scd_type", 1),
        # )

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
