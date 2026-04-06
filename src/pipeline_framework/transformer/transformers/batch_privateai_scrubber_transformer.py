"""
Transformer for batch Private AI PII scrubbing using REST API.

This transformer applies Private AI's batch processing endpoint to scrub PII
from multiple columns in a DataFrame using pandas UDF for true batch processing.
"""

import logging
import os

# Ensure src is in sys.path for UDF workers
import sys

import pandas as pd
import pyspark.sql.functions as F
from config.pipeline_config import PipelineConfig
from pyspark.sql import DataFrame
from pyspark.sql.functions import pandas_udf
from transformer.base_transformer import BaseTransformer

# Handle __file__ potentially not being defined in DLT/notebook context
try:
    src_path = os.path.abspath(os.path.join(os.path.dirname(__file__), "../../.."))
    if src_path not in sys.path:
        sys.path.insert(0, src_path)
except NameError:
    # __file__ not defined, imports will work via installed wheel package
    pass

logger = logging.getLogger(__name__)


class BatchPrivateAIScrubberTransformer(BaseTransformer):
    """
    Transformer that applies batch Private AI scrubbing to configured columns.

    Uses BatchScrubberPrivateAIRESTAPI to process multiple text values
    in a single API call for better performance.

    Configuration (in otherproperties):
        scrub_columns: List of column names to scrub
        privateai_url: Private AI REST API base URL
        privateai_config: Dict of Private AI configuration options
        privateai_batch_size: Number of items to send per batch API call (default: 500)
        privateai_phone_region: Phone number region code (default: "US")
        privateai_max_retries: Maximum retry attempts (default: 3)
        privateai_backoff_factor: Backoff multiplier for retries (default: 2)
    """

    def __init__(self, config: PipelineConfig, enable_logging: bool = True):
        """
        Initialize the batch Private AI scrubber transformer.

        Args:
            config: Pipeline configuration object
            enable_logging: Whether to enable logging output
        """
        # Fetch the batch_privateai_scrubber section
        transformer_config = config.batch_privateai_scrubber or {}

        # Extract each setting with defaults
        self.scrub_columns = transformer_config.get("scrub_columns", [])
        # Get table-specific num_partitions
        self.num_partitions = transformer_config.get("num_partitions")
        self.url = transformer_config.get("privateai_url")
        self.privateai_config = transformer_config.get("privateai_config", {})
        self.phone_region = transformer_config.get("privateai_phone_region", "US")
        self.max_retries = transformer_config.get("privateai_max_retries", 3)
        self.backoff_factor = transformer_config.get("privateai_backoff_factor", 2)
        self.batch_size = transformer_config.get("privateai_batch_size", 500)
        self.enable_logging = enable_logging
        self.condition = transformer_config.get("condition")
        if self.url is None or self.url == "":
            raise ValueError("privateai_url is required")
        self._scrub_batch_udf = None

    def _get_scrub_udf(self):
        if self._scrub_batch_udf is not None:
            return self._scrub_batch_udf

        # Capture config for closure
        url = self.url
        privateai_config = self.privateai_config
        phone_region = self.phone_region
        max_retries = self.max_retries
        backoff_factor = self.backoff_factor
        batch_size = self.batch_size

        # Create pandas UDF
        @pandas_udf("string")
        def scrub_batch(texts: pd.Series) -> pd.Series:
            """Pandas UDF that processes a batch of texts."""

            import os
            import sys

            try:
                src_path = os.path.abspath(
                    os.path.join(os.path.dirname(__file__), "../../..")
                )
                if src_path not in sys.path:
                    sys.path.insert(0, src_path)
            except NameError:
                # __file__ not defined in DLT context, imports work via wheel
                pass

            from utils.scrubber.privateai_rest_api_scrubber import (
                BatchScrubberPrivateAIRESTAPI,
            )

            # Create scrubber once per batch
            scrubber = BatchScrubberPrivateAIRESTAPI(
                url=url,
                config=privateai_config,
                backoff_factor=backoff_factor,
                phone_number_region=phone_region,
                max_retries=max_retries,
            )

            # Convert series to list, handling nulls
            text_list = texts.fillna("").tolist()

            try:
                # CHUNKED BATCH PROCESSING - split large batches
                total_items = len(text_list)

                # If batch is within limit, send all at once
                if total_items <= batch_size:
                    scrubbed = scrubber.post(text=text_list)
                else:
                    # Split into chunks and process
                    scrubbed = []
                    for i in range(0, total_items, batch_size):
                        chunk = text_list[i : i + batch_size]
                        chunk_result = scrubber.post(text=chunk)
                        scrubbed.extend(chunk_result)

                if scrubbed and len(scrubbed) == len(text_list):
                    return pd.Series(scrubbed)
                else:
                    error_msg = (
                        f"Batch scrubbing returned unexpected count: "
                        f"expected {len(text_list)}, got {len(scrubbed) if scrubbed else 0}"
                    )
                    # Logging is not available in UDF, so just raise
                    raise RuntimeError(error_msg)
            except Exception:
                # Logging is not available in UDF, so just raise
                raise

        self._scrub_batch_udf = scrub_batch
        return self._scrub_batch_udf

    def _transform(self, df: DataFrame) -> DataFrame:
        """
        Apply Private AI batch scrubbing to configured columns using pandas UDF.

        Args:
            df: Input DataFrame

        Returns:
            DataFrame with scrubbed columns
        """
        logger.warning(
            f"[DEBUG] _transform called with columns in dataframe: {df.columns}"
        )
        logger.warning(f"[DEBUG] scrub_columns config: {self.scrub_columns}")

        if not self.scrub_columns:
            if self.enable_logging:
                logger.info("No columns configured for Private AI batch scrubbing")
            return df

        if self.enable_logging:
            logger.info(
                f"Starting Private AI batch scrubbing for {len(self.scrub_columns)} columns"
            )

        # PARTITIONING LOGIC
        if self.num_partitions:
            # Use the value from YAML (Table-wise)
            num_partitions = int(self.num_partitions)
            if self.enable_logging:
                logger.info(f"Using configured partitions: {num_partitions}")
        else:
            # Fallback: Dynamic Cluster-Aware partitioning (cores * 4)
            default_parallelism = df.sparkSession.sparkContext.defaultParallelism
            num_partitions = default_parallelism * 4
            if self.enable_logging:
                logger.info(f"Using dynamic fallback partitions: {num_partitions}")

        scrub_udf = self._get_scrub_udf()
        # Repartition so each partition maps ~1 batch → parallel ECS calls

        df = df.repartition(num_partitions)

        # Apply pandas UDF to each column
        for column in self.scrub_columns:
            if self.enable_logging:
                logger.info(f"Scrubbing column: {column} (Condition: {self.condition})")
            if self.condition:
                # Apply UDF ONLY where condition is true, keep original otherwise
                df = df.withColumn(
                    column,
                    F.when(F.expr(self.condition), scrub_udf(F.col(column))).otherwise(
                        F.col(column)
                    ),
                )
            else:
                # No condition provided, scrub everything
                df = df.withColumn(column, scrub_udf(F.col(column)))

        if self.enable_logging:
            logger.info("Private AI batch scrubbing completed")

        return df
