"""
Streaming Table Builder - utilities for registering streaming tables
Platform-agnostic wrapper around streaming pipeline functions
"""

import logging
import re

import dlt
from config.pipeline_config import PipelineConfig
from pyspark import pipelines as dp
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import coalesce, col, current_timestamp, lit, struct, when
from pyspark.sql.types import StructType
from reader.base_reader import BaseReader
from transformer.base_transformer import BaseTransformer

logger = logging.getLogger(__name__)


def _table_exists_uc(spark: SparkSession, fqtn: str) -> bool:
    """
    Robust UC table existence check: supports fully qualified catalog.schema.table
    Falls back to catalog.tableExists for non-UC names.
    """
    parts = fqtn.split(".")
    try:
        parts = fqtn.split(".")
        if len(parts) == 3:
            catalog, schema, table = parts
            rows = spark.sql(
                f"SHOW TABLES IN {catalog}.{schema} LIKE '{table}'"
            ).collect()
            return len(rows) > 0
        # Fallback: DESCRIBE TABLE for 2-part or 1-part names (allowed in DLT)
        spark.sql(f"DESCRIBE TABLE {fqtn}").limit(1).collect()
        return True
    except Exception:
        return False


def _build_pk_join_expr(left: DataFrame, right: DataFrame, primary_keys: list[str]):
    return [left[pk] == right[pk] for pk in primary_keys]


def _build_pk_equality_sql(l_alias: str, r_alias: str, primary_keys: list[str]) -> str:
    return " AND ".join([f"{l_alias}.{pk} = {r_alias}.{pk}" for pk in primary_keys])


class StreamingTableBuilder:
    """Class-based utilities for building and registering streaming tables"""

    @classmethod
    def register_streaming_table(cls, config: PipelineConfig):
        """
        Register a streaming table in the pipeline

        Args:
            config: PipelineConfig object containing table settings
        """
        # Construct full table name if catalog/schema are provided
        if config.catalog and config.schema:
            table_name = f"{config.catalog}.{config.schema}.{config.table}"
            q_table_name = f"{config.catalog}.{config.schema}.{config.table}_quarantine"
        else:
            table_name = config.table
            q_table_name = f"{config.table}_quarantine"

        table_properties = config.table_properties

        layer = getattr(config, "metadata", {}).get("layer") if config else None
        if layer == "silver":
            dp.create_streaming_table(
                name=table_name,
                table_properties=table_properties,
                expect_all_or_drop={
                    "Cleaned": "error_details IS NULL",
                },
            )
            # dp.create_streaming_table(name=q_table_name)
            dp.create_streaming_table(name=f"{q_table_name}_latest")
        else:
            dp.create_streaming_table(
                name=table_name,
                table_properties=table_properties,
            )

    @classmethod
    def build_append_flow(
        cls,
        config: PipelineConfig,
        reader: BaseReader,
        transformer: BaseTransformer = None,
    ):
        """
        Build an append flow for streaming data

        Args:
            config: PipelineConfig object containing table settings
            reader: Reader instance to get data
            transformer: Optional transformer to apply
        """
        # Construct full table name if catalog/schema are provided
        if config.catalog and config.schema:
            target_table = f"{config.catalog}.{config.schema}.{config.table}"
        else:
            target_table = config.table

        @dp.append_flow(
            name=f"{target_table}_append_flow".replace(".", "_"), target=target_table
        )
        def append_flow():
            # Read data
            df = reader.read()

            # Apply transformation if provided
            if transformer:
                df = transformer.transform()(df)

            return df

    @classmethod
    def register_cdc_flow(
        cls,
        target: str,
        source: str,
        primary_keys: list,
        sequence_by: list = None,
        flow_name: str | None = None,
        **kwargs,
    ):
        """
        Register a CDC (Change Data Capture) flow

        Args:
            target: Target table name
            source: Source table name or DataFrame
            primary_keys: List of primary key column names for deduplication
            sequence_by: List of column names to use for ordering changes (e.g., timestamps)
            **kwargs: Additional arguments to pass to streaming pipeline

        Returns:
            CDC flow registration result
        """
        # Prepare sequence_by column - required by CDC
        if sequence_by:
            if len(sequence_by) == 1:
                sequence_col = col(sequence_by[0])
            else:
                sequence_col = struct(*[col(c) for c in sequence_by])
        else:
            # If no sequence_by provided, use load_ts which is added by load_timestamp transformer
            sequence_col = col("load_ts")
        default_flow_name = f"{target.replace('.', '_')}_cdc_flow"
        safe_flow_name = flow_name or default_flow_name
        dp.create_auto_cdc_flow(
            flow_name=safe_flow_name,
            target=target,
            source=source,
            keys=primary_keys,
            sequence_by=sequence_col,
        )

    @classmethod
    def register_view(
        cls,
        config: PipelineConfig,
        reader: BaseReader,
        transformer: BaseTransformer = None,
        view_name: str = None,
        full_replay_view_name: str = None,
    ):
        """
        Register a view for querying data without storing it

        Args:
            config: PipelineConfig object containing view settings
            reader: Reader instance to get data
            transformer: Optional transformer to apply
            view_name: Required view name (cannot be None)

        Raises:
            ValueError: If view_name is None
        """
        # Validate that view_name is provided
        if view_name is None:
            raise ValueError("view_name cannot be None - a view name must be provided")

        @dp.view(
            name=view_name,
        )
        def view():
            # Read data
            df = reader.read()

            # 2. If a replay view is provided, merge it
            if full_replay_view_name:
                try:
                    # Determine if we should read as a stream or static table
                    if df.isStreaming:
                        replay_src = dlt.read_stream(full_replay_view_name)
                    else:
                        replay_src = dlt.read(full_replay_view_name)

                    # Process the replay data to match the target logic
                    repro_df = (
                        replay_src.filter("lower(recovery_status) = 'ready'")
                        .withColumn("recovery_status", lit("reprocessing"))
                        .withColumn("reprocessed_flag", lit(True))
                    )

                    # Ensure schema alignment: Select only columns present in the main df
                    # This prevents 'Union' errors if the replay view has extra metadata columns
                    repro_df = repro_df.select(*df.columns)

                    # Union the two datasets
                    df = df.unionByName(repro_df)
                except Exception as e:
                    # In DLT, if full_replay_view_name doesn't exist yet,
                    # it's usually better to let DLT handle the dependency graph
                    # or log the warning.
                    raise e
                    # print(f"Warning: Could not merge {full_replay_view_name}: {str(e)}")

                # Apply transformation if provided
                if transformer:
                    df = transformer.transform()(df)

                return df

    @classmethod
    def quarantine_merge_flow(
        cls,
        target: str,
        source: str,
        config: "PipelineConfig",
        # keys: list,  # Primary keys needed for the merge
        transformer: "BaseTransformer" = None,
        condition: str | None = None,
        flow_name: str | None = None,
    ):
        """
        Builds a merge flow that updates recovery_status based on reprocessing success/failure and inserts new records.
        """
        if not target or not source:
            raise ValueError("Target and source cannot be empty")

        proposed_name = flow_name or f"{target}_merge_from_{source}"
        safe_name = re.sub(r"[^A-Za-z0-9_]", "_", proposed_name)

        # Note: Using dlt.apply_changes is the DLT way to perform Upserts
        @dp.view(name=f"{safe_name}_prepared")
        def prepare_data():
            spark = (
                SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()
            )

            # 1. Load Data (SQL or Table)
            src = source.strip()
            is_sql = bool(re.match(r"(?is)^\(?\s*select\b", src))
            df = spark.sql(src) if is_sql else dlt.read_stream(src)

            # 2. Apply Transformer and Filter
            if transformer:
                df = transformer.transform()(df)
            if condition and condition.strip():
                df = df.filter(condition)

            # 3. Apply the 3 Business Rules for recovery_status
            # Rule 1: Reprocessed=True & error_details is Null -> 'completed'
            # Rule 2: Reprocessed=True & error_details is Not Null -> 'failed'
            # Rule 3: Reprocessed=False -> status remains same or set to 'initial'
            df = df.withColumn(
                "recovery_status",
                when(
                    col("reprocessed_flag") & col("error_details").isNull(),
                    lit("completed"),
                )
                .when(
                    col("reprocessed_flag") & col("error_details").isNotNull(),
                    lit("failed"),
                )
                .otherwise(
                    coalesce(col("recovery_status"), lit("failed"))
                ),  # Keep existing if flag is false
            ).withColumn("quarantined_at", current_timestamp())

            return df

        # 4. Define the DLT Apply Changes (Merge)
        # This replaces the append_flow to allow Upserts
        dp.apply_changes(
            name=f"{safe_name}_prepared",
            target=target,
            source=f"{safe_name}_prepared",
            keys=config.identity,
            sequence_by=col("quarantined_at"),  # Ensures latest record wins
            stored_as_scd_type=1,
        )

    # @classmethod
    # def quarantine_append_flow(
    #     cls,
    #     target: str,
    #     source: str,  # view/table name
    #     config: "PipelineConfig",
    #     reader: "BaseReader" = None,
    #     transformer: "BaseTransformer" = None,
    #     condition: str | None = None,  # SQL predicate e.g. "error_details IS NULL"
    #     flow_name: str | None = None,  # optional custom name
    # ):
    #     """
    #     Build an append flow that reads from a view (or SQL), applies an optional
    #     transformer and condition, and appends to the target.

    #     Args:
    #         target: Fully-qualified target table (or simple name if not using UC)
    #         source: View/table name or a SELECT SQL statement
    #         config: PipelineConfig (kept for consistency)
    #         reader: Optional, unused if 'source' is a view/SQL
    #         transformer: Optional transformer to apply
    #         condition: Optional SQL predicate string, e.g., "error_details IS NULL"
    #         flow_name: Optional explicit flow name
    #     """
    #     if not target:
    #         raise ValueError("target cannot be empty")
    #     if not source:
    #         raise ValueError("source cannot be empty")

    #     # Auto-generate a readable, safe flow name
    #     proposed_name = flow_name or f"{target}_append_from_{source}"
    #     safe_name = re.sub(r"[^A-Za-z0-9_]", "_", proposed_name)

    #     @dp.append_flow(name=safe_name, target=target)
    #     def append_flow():
    #         spark = SparkSession.getActiveSession()
    #         if spark is None:
    #             spark = SparkSession.builder.getOrCreate()

    #         src = source.strip()
    #         is_sql = bool(re.match(r"(?is)^\(?\s*select\b", src))

    #         if is_sql:
    #             df = spark.sql(src)
    #         else:
    #             # assumes 'source' is a registered view or existing table
    #             try:
    #                 df = spark.readStream.table(src)
    #             except Exception:
    #                 # Fallback to regular table read if readStream fails
    #                 df = spark.table(src)

    #         if transformer:
    #             df = transformer.transform()(df)

    #         if condition and condition.strip():
    #             df = df.filter(condition)

    #         df = df.withColumn(
    #             "recovery_status",
    #             lit("failed").cast("string"),
    #         )
    #         df = df.withColumn("reprocessed_flag", lit(True).cast("boolean"))
    #         df = df.withColumn("quarantined_at", current_timestamp())

    #         return df

    @classmethod
    def register_quarantine_ready_view(
        cls,
        config,
        transformer,
        view_name: str,
        extra_condition: str | None = None,  # e.g. "processed_at IS NULL"
        q_table_override: str | None = None,  # when you want to pass a specific source
    ) -> str:
        """
        Registers a view that:
          - reads the quarantine table/view,
          - filters recover_status='ready' (+ optional condition),
          - drops quarantine-only cols,
          - re-applies the full silver transformer pipeline.

        The resulting view can be used as the 'source' for a CDC flow that merges into silver.
        """

        # Derive quarantine table name if not explicitly provided
        if q_table_override:
            q_source = q_table_override
        else:
            if config.catalog and config.schema:
                q_source = f"{config.catalog}.{config.schema}.{config.table}_quarantine"
            else:
                q_source = f"{config.table}_quarantine"

        safe_view_name = re.sub(r"[^A-Za-z0-9_]", "_", view_name)

        try:

            @dp.view(name=safe_view_name)
            def quarantine_ready_view():
                from utils.quarantine_manager import QuarantineManager

                df = QuarantineManager.build_ready_replay_df(
                    source=q_source,
                    transformer=transformer,
                    extra_condition=extra_condition,
                    streaming=True,  # continuous replay
                )

                ready_df = (
                    df.filter("lower(recovery_status) = 'ready'")
                    .withColumn("recovery_status", lit("reprocessing"))
                    .withColumn("reprocessed_flag", lit(True))
                )

                # if transformer:
                #     ready_df = transformer.transform()(ready_df)

                return ready_df

        except Exception:
            from utils.quarantine_manager import QuarantineManager

            df = QuarantineManager.build_ready_replay_df(
                source=q_source,
                transformer=transformer,
                extra_condition=extra_condition,
                streaming=False,  # temp view works in batch mode
            )
            ready_df = (
                df.filter("lower(recovery_status) = 'ready'")
                .withColumn("recovery_status", lit("reprocessing"))
                .withColumn("reprocessed_flag", lit(True))
                # Ensure we have a sequencing column for the CDC flow
                .withColumn("last_modified_time", col("quarantined_at"))
            )
            ready_df.createOrReplaceTempView(safe_view_name)
            if transformer:
                ready_df = transformer.transform()(ready_df)

        return safe_view_name

    @classmethod
    def register_controlled_replay_merge_flow(
        cls,
        *,
        config,
        replay_view_name: str,
        target_table: str,
        quarantine_table: str,
        primary_keys: list[str],
        last_modified_col: str = "last_modified_time",
        quarantine_time_col: str = "quarantined_at",
        prev_exist_flag_col: str | None = None,
        flow_name: str | None = None,
        exclude_from_target: list[str] | None = None,
        # optional fallbacks for schema derivation:
        reader=None,
        transformer=None,
        input_schema: StructType | None = None,
        skip_if_table_missing: bool = True,
    ) -> str:
        spark = SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()
        safe_flow_name = re.sub(
            r"[^A-Za-z0-9_]",
            "_",
            flow_name or f"{config.table}_controlled_replay_merge",
        )

        # ---------------- 0) First-run guard: skip if the Silver table doesn't exist ----------------
        if not _table_exists_uc(spark, target_table):
            msg = (
                f"[ControlledReplay:{safe_flow_name}] Skipping: target table not found yet: {target_table}. "
                f"(First run is expected to create it; set skip_if_table_missing=False to error instead.)"
            )
            if skip_if_table_missing:
                logger.info(msg)
                return f"{safe_flow_name}_skipped_first_run"
            else:
                raise RuntimeError(msg)

        # Also ensure quarantine table exists (optional but safer)
        if not _table_exists_uc(spark, quarantine_table):
            logger.info(
                f"[ControlledReplay:{safe_flow_name}] Quarantine table not found: {quarantine_table}. Skipping."
            )
            return f"{safe_flow_name}_skipped_no_quarantine"

        # ---------------- 1) Resolve target columns  ----------------
        exclude = set(exclude_from_target or [])

        target_cols: list[str]

        try:
            ref_df = spark.table(target_table).limit(0)  # zero rows; only schema
            ref_cols = [f.name for f in ref_df.schema.fields]
            target_cols = [c for c in ref_cols if c not in exclude]
        except Exception:
            # Fallback: derive via transformer on empty DF
            if input_schema is None:
                if reader and hasattr(reader, "get_schema"):
                    input_schema = reader.get_schema()
                else:
                    raise ValueError(
                        "Cannot resolve target schema: reference_view_name not available "
                        "and no input_schema/reader provided."
                    ) from None
            if transformer is None:
                raise ValueError(
                    "Transformer is required to derive schema from empty input."
                ) from None

            empty_input_df = spark.createDataFrame([], schema=input_schema)
            transformed_empty_df = transformer.transform()(empty_input_df)
            ref_cols = [f.name for f in transformed_empty_df.schema.fields]
            target_cols = [c for c in ref_cols if c not in exclude]

        # Validate PKs
        missing_pks = [pk for pk in primary_keys if pk not in target_cols]
        if missing_pks:
            raise ValueError(
                f"Primary keys missing from reference schema: {missing_pks}"
            )

        non_pk_target_cols = [c for c in target_cols if c not in set(primary_keys)]
        insert_target_cols = list(target_cols)  # include PKs

        # ---------------- 2) Build classification DataFrames  ----------------
        r_df = spark.table(replay_view_name)

        # Ensure silver table exists/visible
        try:
            t_df = spark.table(target_table)
        except Exception as e:
            raise RuntimeError(
                f"Target silver table not found/visible: {target_table}. "
                f"Ensure register_streaming_table() created it before controlled replay. {e}"
            ) from None

        # Only bring the columns needed from target to classify
        t_small = t_df.select(*primary_keys, last_modified_col)

        joined = (
            r_df.join(t_small, _build_pk_join_expr(r_df, t_small, primary_keys), "left")
            .withColumn("matched", col(last_modified_col).isNotNull())
            .withColumn("t_last_modified_time", col(last_modified_col))
        )

        # Eligible sets
        to_update_df = joined.filter(
            col("matched") & (col("t_last_modified_time") < col(quarantine_time_col))
        ).select(r_df.columns)
        to_insert_pred = ~col("matched")
        if prev_exist_flag_col:
            to_insert_pred = to_insert_pred & (
                col(prev_exist_flag_col).cast("boolean") == lit(False)
            )
        to_insert_df = joined.filter(to_insert_pred).select(r_df.columns)

        conflict_df = joined.filter(
            col("matched") & (col("t_last_modified_time") >= col(quarantine_time_col))
        ).select(r_df.columns)

        # ---------------- 3) MERGE into silver using Delta Lake API ----------------
        from delta.tables import DeltaTable

        delta_target = DeltaTable.forName(spark, target_table)

        update_set_map = {
            c: f"r.{c}" for c in non_pk_target_cols if c != last_modified_col
        }
        update_set_map[last_modified_col] = "current_timestamp()"
        insert_value_map = {}
        for c in insert_target_cols:
            insert_value_map[c] = (
                "current_timestamp()" if c == last_modified_col else f"r.{c}"
            )

        cond_sql = _build_pk_equality_sql("t", "r", primary_keys)

        # UPDATE-only
        delta_target.alias("t").merge(
            source=to_update_df.alias("r"), condition=cond_sql
        ).whenMatchedUpdate(set=update_set_map).execute()

        # INSERT-only
        delta_target.alias("t").merge(
            source=to_insert_df.alias("r"), condition=cond_sql
        ).whenNotMatchedInsert(values=insert_value_map).execute()

        # ---------------- 4) Mark quarantine rows ----------------
        # Build PK-only DataFrames
        pk_cols = primary_keys
        pk_reprocessed_df = (
            to_update_df.select(*pk_cols)
            .unionByName(to_insert_df.select(*pk_cols))
            .dropDuplicates()
        )
        pk_conflict_df = conflict_df.select(*pk_cols).dropDuplicates()

        # Mark reprocessed
        delta_quarantine = DeltaTable.forName(spark, quarantine_table)
        cond_q_r = (
            _build_pk_equality_sql("q", "r", primary_keys)
            + " AND q.recovery_status = 'ready'"
        )
        delta_quarantine.alias("q").merge(
            source=pk_reprocessed_df.alias("r"), condition=cond_q_r
        ).whenMatchedUpdate(
            set={
                "recovery_status": "'reprocessed'",
                "reprocessed_at": "current_timestamp()",
            }
        ).execute()

        # Mark conflicts
        delta_quarantine.alias("q").merge(
            source=pk_conflict_df.alias("r"), condition=cond_q_r
        ).whenMatchedUpdate(
            set={
                "recovery_status": "'conflict'",
                "conflict_reason": "'Silver updated after quarantine: silver.last_modified_time >= quarantined_at'",
                "conflicted_at": "current_timestamp()",
            }
        ).execute()

        return safe_flow_name
