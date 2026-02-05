"""
Streaming Pipeline Coordinator
Main coordinator that orchestrates the pipeline execution flow
"""

import logging

from config.pipeline_config import PipelineConfig
from loader.loader_factory import create_pipeline_loader
from pyspark.sql import SparkSession
from reader.reader_factory import create_reader
from transformer.transformer_factory import create_transformer_pipeline

logger = logging.getLogger(__name__)


def _q(name: str) -> str:
    # Backtick-escape backticks inside names if needed
    return f"`{name.replace('`', '``')}`"


def _table_exists_sql(spark: SparkSession, fqtn: str) -> bool:
    try:
        parts = fqtn.split(".")
        if len(parts) == 3:
            catalog, schema, table = parts
            rows = spark.sql(
                f"SHOW TABLES IN {_q(catalog)}.{_q(schema)} LIKE '{table}'"
            ).collect()
            return len(rows) > 0
        spark.sql(f"DESCRIBE TABLE {_q(fqtn)}").limit(1).collect()
        return True
    except Exception:
        return False


class StreamingPipelineCoordinator:
    """
    Coordinates streaming pipeline execution by orchestrating config building,
    data reading, transformation, and loading phases
    """

    def __init__(
        self,
        config: dict | None = None,
        yaml_path: str | None = None,
        catalog: str = "",
        schema: str = "",
        spark: SparkSession = None,
    ):
        """
        Initialize the pipeline coordinator

        Args:
            config: Pipeline configuration dictionary (deprecated, for backward compatibility)
            yaml_path: Path to YAML configuration file (preferred method)
            catalog: Optional catalog name override
            schema: Optional schema name override
            spark: Optional SparkSession (will be created if not provided)

        Note: Provide either config OR yaml_path, not both.
        """
        if config is not None and yaml_path is not None:
            raise ValueError("Provide either config or yaml_path, not both")
        if config is None and yaml_path is None:
            raise ValueError("Must provide either config or yaml_path")

        self.config = config  # For backward compatibility with pipeline_entry.py
        self.yaml_path = yaml_path
        self.catalog = catalog
        self.schema = schema
        self.spark = spark

    def run(self):
        """Execute the complete pipeline flow"""
        logger.info("Building pipeline configuration...")

        if self.yaml_path:
            # New simplified path: directly parse YAML using from_yaml()
            pipeline_config = PipelineConfig.from_yaml(
                self.yaml_path,
                catalog=self.catalog,
                schema=self.schema,
                spark=self.spark,
            )
        else:
            # Backward compatibility: use from_dict() for dict-based configs
            # This supports pipeline_entry.py which creates table configs programmatically
            pipeline_config = PipelineConfig.from_dict(
                self.config, catalog=self.catalog, schema=self.schema, spark=self.spark
            )

        logger.info("Initializing data reader...")
        reader = create_reader(pipeline_config)

        # main_stream_df = reader.read()
        # processed_df = main_stream_df
        # layer = getattr(pipeline_config, "metadata", {}).get("layer")
        # # 2. Silver Layer: Quarantine Reprocessing Logic
        # if layer == "silver":
        #     logger.info("Silver layer detected. Checking for records to reprocess...")
        #     # quarantine_table = f"{pipeline_config.catalog}.{pipeline_config.schema}.{pipeline_config.table}_quarantine"
        #     quarantine_table = f"ctl_external_contractors_v4c_silver.chimeradb.{pipeline_config.table}_quarantine"
        #     spark = SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()
        #     target_table = f"{pipeline_config.catalog}.{pipeline_config.schema}.{pipeline_config.table}"
        #     target_q_table = quarantine_table

        #     # if _table_exists_sql(spark, target_table) and _table_exists_sql(spark, quarantine_table):
        #     try:
        #         # Read quarantine as a batch
        #         quarantine_df = self.spark.read.table(quarantine_table)
        #         # Filter for 'READY' and update status to 'REPROCESSING'
        #         # We use .withColumn to overwrite the status field
        #         repro_df = (
        #             quarantine_df
        #             .filter("recovery_status = 'ready'")
        #             .withColumn("recovery_status", lit("reprocessing"))
        #             .withColumn("reprocessed_flag", lit(True).cast("boolean"))
        #         )

        #         # Ensure schema alignment: remove extra quarantine metadata columns
        #         # (e.g., 'quarantine_reason', 'date_added') to match main_stream_df
        #         final_repro_df = repro_df.select(main_stream_df.columns)

        #         # Union with the main stream
        #         processed_df = main_stream_df.unionByName(final_repro_df)
        #         logger.info(f"Integrated records from {quarantine_table} for reprocessing.")

        #     except Exception as e:
        #         logger.warning(f"Quarantine table not found or empty: {e}")
        #         raise e
        #         processed_df = main_stream_df
        # else:
        #     processed_df = main_stream_df

        # compat_reader = StaticReader(processed_df)

        logger.info("Creating transformer pipeline...")
        transformer = create_transformer_pipeline(
            pipeline_config.transformers, pipeline_config
        )

        logger.info("Initializing pipeline loader...")
        loader = create_pipeline_loader(pipeline_config)

        quarantine_table = f"ctl_external_contractors_v4c_silver.chimeradb.{pipeline_config.table}_quarantine"
        logger.info("Building and registering streaming tables...")
        loader.build_and_register(reader, transformer, quarantine_name=quarantine_table)

        logger.info("Pipeline execution complete!")
        return loader
