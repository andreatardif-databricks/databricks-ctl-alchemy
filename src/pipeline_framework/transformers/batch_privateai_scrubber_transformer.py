"""
Transformer for batch Private AI PII scrubbing using REST API.

Uses Private AI's batch processing endpoint to scrub PII
from multiple columns in a DataFrame using pandas UDF for true batch processing.
"""

import logging
import os
import sys

import pandas as pd
import pyspark.sql.functions as F
from pyspark.sql import DataFrame
from pyspark.sql.functions import pandas_udf

from transformers import BaseTransformer

# Handle __file__ potentially not being defined in DLT/notebook context
try:
    src_path = os.path.abspath(os.path.join(os.path.dirname(__file__), "../../.."))
    if src_path not in sys.path:
        sys.path.insert(0, src_path)
except NameError:
    pass

logger = logging.getLogger(__name__)


class BatchPrivateAIScrubberTransformer(BaseTransformer):
    """
    Transformer that applies batch Private AI scrubbing to configured columns.

    Configuration (in batch_privateai_scrubber):
        scrub_columns: List of column names to scrub
        privateai_url: Private AI REST API base URL
        privateai_config: Dict of Private AI configuration options
        privateai_batch_size: Number of items to send per batch API call (default: 500)
        privateai_phone_region: Phone number region code (default: "US")
        privateai_max_retries: Maximum retry attempts (default: 3)
        privateai_backoff_factor: Backoff multiplier for retries (default: 2)
    """

    def __init__(self, config, enable_logging: bool = True):
        transformer_config = config.batch_privateai_scrubber or {}

        self.scrub_columns = transformer_config.get("scrub_columns", [])
        self.url = transformer_config.get("privateai_url")
        self.privateai_config = transformer_config.get("privateai_config", {})
        self.phone_region = transformer_config.get("privateai_phone_region", "US")
        self.max_retries = transformer_config.get("privateai_max_retries", 3)
        self.backoff_factor = transformer_config.get("privateai_backoff_factor", 2)
        self.batch_size = transformer_config.get("privateai_batch_size", 500)
        self.enable_logging = enable_logging

        if self.url is None or self.url == "":
            raise ValueError("privateai_url is required")
        self._scrub_batch_udf = None

    def _get_scrub_udf(self):
        if self._scrub_batch_udf is not None:
            return self._scrub_batch_udf

        url = self.url
        privateai_config = self.privateai_config
        phone_region = self.phone_region
        max_retries = self.max_retries
        backoff_factor = self.backoff_factor
        batch_size = self.batch_size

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
                pass

            from utils.scrubber.privateai_rest_api_scrubber import (
                BatchScrubberPrivateAIRESTAPI,
            )

            scrubber = BatchScrubberPrivateAIRESTAPI(
                url=url,
                config=privateai_config,
                backoff_factor=backoff_factor,
                phone_number_region=phone_region,
                max_retries=max_retries,
            )

            text_list = texts.fillna("").tolist()

            try:
                total_items = len(text_list)

                if total_items <= batch_size:
                    scrubbed = scrubber.post(text=text_list)
                else:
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
                    raise RuntimeError(error_msg)
            except Exception:
                raise

        self._scrub_batch_udf = scrub_batch
        return self._scrub_batch_udf

    def _transform(self, df: DataFrame) -> DataFrame:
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

        scrub_udf = self._get_scrub_udf()

        for column in self.scrub_columns:
            if self.enable_logging:
                logger.info(f"Scrubbing column (Private AI batch): {column}")
            if column in df.columns:
                df = df.withColumn(column, scrub_udf(F.col(column)))

        if self.enable_logging:
            logger.info("Private AI batch scrubbing completed")

        return df
