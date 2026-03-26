"""
Data loaders and DLT registration utilities for the pipeline framework.

Two loader types:
- AppendLoader: Registers streaming table + append flow
- MergeLoader: Registers streaming table + view + CDC flow (with optional reprocessing)
"""

import logging
import os
import re
import sys
import time
from abc import ABC, abstractmethod

import dlt
from pyspark import pipelines as dp
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    current_timestamp,
    expr,
    lit,
    struct,
)

# Ensure local `utils` package is importable
try:
    src_path = os.path.abspath(os.path.join(os.path.dirname(__file__), "../.."))
    if src_path not in sys.path:
        sys.path.insert(0, src_path)
except NameError:
    pass

from utils.delta_utils import is_table_exist  # noqa: E402
from utils.monitoring.operational_metric import OperationalMetric  # noqa: E402

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# DLT registration helpers
# ---------------------------------------------------------------------------


def register_streaming_table(config):
    """Register a streaming table with appropriate expectations per layer."""
    layer = getattr(config, "metadata", {}).get("layer")

    if config.target_catalog and config.target_schema and layer == "silver":
        table_name = f"{config.target_catalog}.{config.target_schema}.{config.table}"
        quarantine_table_name = (
            f"{config.target_catalog}.{config.target_schema}.{config.table}_quarantine"
        )
    else:
        table_name = config.table
        quarantine_table_name = f"{config.table}_quarantine"

    table_properties = config.table_properties

    layer = getattr(config, "metadata", {}).get("layer") if config else None
    if layer == "silver":
        dp.create_streaming_table(name=quarantine_table_name)
        dp.create_streaming_table(
            name=table_name,
            table_properties=table_properties,
            expect_all_or_drop={"Cleaned": "error_details IS NULL"},
        )
    elif layer == "bronze":
        dp.create_streaming_table(
            name=table_name,
            table_properties=table_properties,
            expect_all={"no_rescued_data": "_rescued_data IS NULL"},
        )
    else:
        dp.create_streaming_table(
            name=table_name,
            table_properties=table_properties,
        )


def build_append_flow(config, reader, transformer=None):
    """Register an append_flow for streaming data."""
    if config.target_catalog and config.target_schema:
        target_table = f"{config.target_catalog}.{config.target_schema}.{config.table}"
    else:
        target_table = config.table

    @dp.append_flow(
        name=f"{target_table}_append_flow".replace(".", "_"), target=target_table
    )
    def append_flow():
        df = reader.read()
        if transformer:
            df = transformer.transform()(df)
        return df


def register_view(config, reader, transformer=None, view_name=None):
    """Register a view for querying data without storing it."""
    if view_name is None:
        raise ValueError("view_name cannot be None - a view name must be provided")

    @dp.view(name=view_name)
    def view():
        df = reader.read()
        if transformer:
            df = transformer.transform()(df)
        df = df.withColumn("last_modified_time", current_timestamp())
        return df


def register_cdc_flow(
    target,
    source,
    primary_keys,
    sequence_by=None,
    apply_as_truncates=None,
    apply_as_deletes=None,
    except_column_list=None,
    stored_as_scd_type=1,
    flow_name=None,
    layer=None,
    **kwargs,
):
    """Register a CDC flow using the AUTO CDC API."""
    table_name_only = target.split(".")[-1]
    default_flow_name = f"{table_name_only}_cdc_flow"
    safe_flow_name = flow_name or default_flow_name

    if sequence_by:
        if len(sequence_by) == 1:
            sequence_col = col(sequence_by[0])
        else:
            sequence_col = struct(*[col(c) for c in sequence_by])
    else:
        sequence_col = col("load_ts")

    cdc_params = {
        "flow_name": safe_flow_name,
        "target": target,
        "source": source,
        "keys": primary_keys,
        "sequence_by": sequence_col,
        "stored_as_scd_type": stored_as_scd_type,
    }

    if apply_as_truncates:
        cdc_params["apply_as_truncates"] = expr(apply_as_truncates)

    if apply_as_deletes:
        cdc_params["apply_as_deletes"] = expr(apply_as_deletes)

    if except_column_list:
        cdc_params["except_column_list"] = except_column_list

    exclude_cols = except_column_list or []
    if layer != "bronze":
        exclude_cols.extend(["_change_type", "_commit_version", "_commit_timestamp"])

    cdc_params["except_column_list"] = exclude_cols

    dp.create_auto_cdc_flow(**cdc_params)


def quarantine_merge_flow(
    target,
    source,
    config,
    reader=None,
    transformer=None,
    condition=None,
    flow_name=None,
):
    """Build an append flow that reads from a view, applies optional filter, and appends to target."""
    if not target or not source:
        raise ValueError("Target and source cannot be empty")

    proposed_name = flow_name or f"{target}_merge_from_{source}"
    safe_name = re.sub(r"[^A-Za-z0-9_]", "_", proposed_name)

    @dp.view(name=f"{safe_name}_prepared")
    def prepare_data():
        src = source.strip()
        is_sql = bool(re.match(r"(?is)^\(?\s*select\b", src))
        df = config.spark.sql(src) if is_sql else dlt.read_stream(src)
        if transformer:
            df = transformer.transform()(df)
        quarantine_filter = "error_details IS NOT NULL"
        df = df.filter(quarantine_filter)
        df = df.withColumn("last_modified_time", current_timestamp())

        reserved = ["_change_type", "_commit_version", "_commit_timestamp"]
        cols_to_remove = [c for c in reserved if c in df.columns]
        if cols_to_remove:
            df = df.drop(*cols_to_remove)
        return df

    dlt.apply_changes(
        target=target,
        source=f"{safe_name}_prepared",
        keys=config.primary_keys,
        sequence_by=col("last_modified_time"),
        stored_as_scd_type=1,
    )


def register_reprocessing_ready_view(
    config,
    transformer,
    view_name,
    extra_condition=None,
    reprocessing_table_override=None,
):
    """Register a view that reads quarantine, filters recovery_status='ready',
    and re-applies the full silver transformer pipeline."""
    if reprocessing_table_override:
        reprocessing_source = reprocessing_table_override
    else:
        if config.target_catalog and config.target_schema:
            reprocessing_source = (
                f"{config.target_catalog}.commons.reprocessing_records"
            )
        else:
            reprocessing_source = "reprocessing_records"
    safe_view_name = re.sub(r"[^A-Za-z0-9_]", "_", view_name)

    try:

        @dp.view(name=safe_view_name)
        def quarantine_ready_view():
            from utils.reprocessing_manager import ReprocessingManager

            source_condition = f"source_table = '{config.table}'"
            if extra_condition:
                combined_condition = f"({source_condition}) AND ({extra_condition})"
            else:
                combined_condition = source_condition

            df = ReprocessingManager.build_reprocessing_df(
                source=reprocessing_source,
                transformer=transformer,
                extra_condition=combined_condition,
                streaming=True,
            )

            if df is not None:
                ready_df = (
                    df.withColumn("recovery_status", lit("reprocessing"))
                    .withColumn("reprocessed_flag", lit(True))
                    .withColumn("last_modified_time", current_timestamp())
                )

                if "enqueue_time" in ready_df.columns:
                    ready_df = ready_df.withColumn(
                        "enqueue_time", col("enqueue_time").cast("string")
                    )

                return ready_df
            else:
                spark = SparkSession.getActiveSession()
                target_table_fqn = f"`{config.target_catalog}`.`{config.target_schema}`.`{config.table}`"
                target_schema = spark.table(target_table_fqn).schema
                return spark.createDataFrame([], schema=target_schema)

    except Exception:
        from utils.reprocessing_manager import ReprocessingManager

        source_condition = f"source_table = '{config.table}'"
        if extra_condition:
            combined_condition = f"({source_condition}) AND ({extra_condition})"
        else:
            combined_condition = source_condition

        df = ReprocessingManager.build_reprocessing_df(
            source=reprocessing_source,
            transformer=transformer,
            extra_condition=combined_condition,
            streaming=False,
        )
        if df is None:
            spark = SparkSession.getActiveSession()
            target_table_fqn = (
                f"`{config.target_catalog}`.`{config.target_schema}`.`{config.table}`"
            )
            target_schema = spark.table(target_table_fqn).schema
            return spark.createDataFrame([], schema=target_schema)
        ready_df = df.withColumn("recovery_status", lit("reprocessing")).withColumn(
            "reprocessed_flag", lit(True)
        )
        ready_df.createOrReplaceTempView(safe_view_name)
        if transformer:
            ready_df = transformer.transform()(ready_df)

    return safe_view_name


# ---------------------------------------------------------------------------
# Loaders
# ---------------------------------------------------------------------------


class BaseLoader(ABC):
    @abstractmethod
    def __init__(self, config):
        pass

    @abstractmethod
    def build_and_register(self, reader, transformer):
        pass


class AppendLoader(BaseLoader):
    """Loader that uses streaming tables for append operations"""

    def __init__(self, config):
        self.config = config

    def build_and_register(self, reader, transformer):
        start_time = time.time()
        metric_table_name = f"{self.config.target_catalog}.{self.config.target_schema}.{self.config.table}"
        oms = OperationalMetric(
            table_name=metric_table_name,
            labels=getattr(self.config, "monitoring_labels", {}),
            monitoring_client=getattr(self.config, "monitoring_client", None),
        )
        success = False
        try:
            register_streaming_table(self.config)
            build_append_flow(self.config, reader, transformer)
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


class MergeLoader(BaseLoader):
    """Loader that uses streaming tables and CDC flows for merge operations"""

    def __init__(self, config):
        self.config = config

    def build_and_register(self, reader, transformer):
        layer = getattr(self.config, "metadata", {}).get("layer")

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

        reprocessing_staging_exists = False
        reprocessing_staging_table = None

        try:
            register_streaming_table(self.config)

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

                if reprocessing_staging_exists:
                    reprocessing_df = self.config.spark.table(
                        reprocessing_staging_table
                    )
                    filtered_df = reprocessing_df.filter(
                        reprocessing_df["source_table"] == self.config.table
                    )
                    if not filtered_df.isEmpty():
                        full_replay_view_name = (
                            f"{self.config.table}_reprocessing_ready_view"
                        )
                        register_reprocessing_ready_view(
                            config=self.config,
                            transformer=transformer,
                            view_name=full_replay_view_name,
                            reprocessing_table_override=reprocessing_staging_table,
                        )
                        register_cdc_flow(
                            target=target_table,
                            source=full_replay_view_name,
                            primary_keys=self.config.primary_keys,
                            sequence_by=["last_modified_time"]
                            + self.config.sequence_by,
                            flow_name=f"{self.config.table}_replay_flow",
                            layer="bronze",
                        )

            register_view(self.config, reader, transformer, full_view_name)

            # CRITICAL: Always suppress deletes. Data is never destroyed in any layer.
            if layer == "silver":
                register_cdc_flow(
                    target=target_table,
                    source=full_view_name,
                    primary_keys=self.config.primary_keys,
                    sequence_by=["last_modified_time"] + self.config.sequence_by,
                    apply_as_truncates=getattr(self.config, "apply_as_truncates", None),
                    apply_as_deletes="false",
                    except_column_list=getattr(self.config, "except_column_list", None),
                    stored_as_scd_type=getattr(self.config, "stored_as_scd_type", 1),
                )
            else:
                register_cdc_flow(
                    target=target_table,
                    source=full_view_name,
                    primary_keys=self.config.primary_keys,
                    sequence_by=["last_modified_time"] + self.config.sequence_by,
                    layer="bronze",
                    apply_as_truncates=getattr(self.config, "apply_as_truncates", None),
                    apply_as_deletes="false",
                    except_column_list=getattr(self.config, "except_column_list", None),
                    stored_as_scd_type=getattr(self.config, "stored_as_scd_type", 1),
                )

            if target_quarantine_table and layer == "silver":
                quarantine_merge_flow(
                    target=target_quarantine_table,
                    source=full_view_name,
                    config=self.config,
                    condition="error_details IS NOT NULL",
                    flow_name=f"{target_quarantine_table}_quarantine_merge",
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


def create_loader(config) -> BaseLoader:
    """Create a loader based on config.loader type."""
    loader_type = config.loader
    loader_map = {
        "merge": MergeLoader,
        "dlt_merge": MergeLoader,
        "streaming": MergeLoader,
        "cdc": MergeLoader,
        "append": AppendLoader,
        "dlt_append": AppendLoader,
    }
    if loader_type not in loader_map:
        raise ValueError(f"Loader type '{loader_type}' not found")
    return loader_map[loader_type](config)
