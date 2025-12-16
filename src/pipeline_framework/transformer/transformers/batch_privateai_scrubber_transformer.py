"""
Transformer for batch Private AI PII scrubbing using REST API.

This transformer applies Private AI's batch processing endpoint to scrub PII
from multiple columns in a DataFrame using pandas UDF for true batch processing.
"""

import logging

import pandas as pd
import pyspark.sql.functions as F
from config.pipeline_config import PipelineConfig
from pyspark.sql import DataFrame
from pyspark.sql.functions import pandas_udf
from transformer.base_transformer import BaseTransformer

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
        self.config = config

        try:
            transformer_config = config.get("batch_privateai_scrubber", {})
            if not transformer_config:
                logger.warning(
                    "batch_privateai_scrubber config not found, using defaults"
                )
                transformer_config = config.otherproperties.get(
                    "batch_privateai_scrubber", {}
                )

            self.scrub_columns = transformer_config.get("scrub_columns", [])
            self.url = transformer_config.get("privateai_url")
            self.privateai_config = transformer_config.get("privateai_config", {})
            self.phone_region = transformer_config.get("privateai_phone_region", "US")
            self.max_retries = transformer_config.get("privateai_max_retries", 3)
            self.backoff_factor = transformer_config.get("privateai_backoff_factor", 2)
        except Exception as e:
            logger.warning(f"Error loading config, using hardcoded defaults: {str(e)}")
            # Hardcoded config for testing
            self.scrub_columns = ["first_name", "last_name", "phone"]
            self.url = "https://private-ai.private.ctl-contractors.ctlinternal.org:443"
            self.privateai_config = {
                "entity_detection": {
                    "entity_types": [
                        {
                            "type": "ENABLE",
                            "value": [
                                "PHONE_NUMBER",
                                "EMAIL",
                                "SSN",
                                "NAME",
                                "ADDRESS",
                                "DATE_OF_BIRTH",
                            ],
                        },
                    ],
                    "return_entity": True,
                }
            }
            self.phone_region = "US"
            self.max_retries = 3
            self.backoff_factor = 2

        self.enable_logging = enable_logging

        # Debug logging
        logger.warning(
            f"[DEBUG] BatchPrivateAIScrubber initialized with scrub_columns: {self.scrub_columns}, url: {self.url}"
        )

        # Validate required config
        if not self.url:
            logger.warning("privateai_url not found in config, using hardcoded default")
            self.url = "https://private-ai.private.ctl-contractors.ctlinternal.org:443"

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

        # Create pandas UDF
        @pandas_udf("string")
        def scrub_batch(texts: pd.Series) -> pd.Series:
            """Pandas UDF that processes a batch of texts."""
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
                # TRUE BATCH PROCESSING - send all texts in one API call
                scrubbed = scrubber.post(text=text_list)

                if scrubbed and len(scrubbed) == len(text_list):
                    return pd.Series(scrubbed)
                else:
                    logger.warning(
                        f"Batch scrubbing returned unexpected count: "
                        f"expected {len(text_list)}, got {len(scrubbed) if scrubbed else 0}"
                    )
                    return pd.Series(["[SCRUBBING ERROR]"] * len(text_list))
            except Exception as e:
                logger.error(f"Error in batch scrubbing: {str(e)}")
                return pd.Series(["[SCRUBBING ERROR]"] * len(text_list))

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

        # Get or create pandas UDF (lazy initialization)
        scrub_udf = self._get_scrub_udf()

        # Apply pandas UDF to each column
        for column in self.scrub_columns:
            if self.enable_logging:
                logger.info(f"Scrubbing column (Private AI batch): {column}")
            df = df.withColumn(column, scrub_udf(F.col(column)))

        if self.enable_logging:
            logger.info("Private AI batch scrubbing completed")

        return df
