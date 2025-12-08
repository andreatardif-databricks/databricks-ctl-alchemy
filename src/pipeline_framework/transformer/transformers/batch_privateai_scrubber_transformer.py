"""
Transformer for batch Private AI PII scrubbing using REST API.

This transformer applies Private AI's batch processing endpoint to scrub PII
from multiple columns in a DataFrame.
"""

import logging

import pyspark.sql.functions as F
from config.pipeline_config import PipelineConfig
from pyspark.sql import DataFrame
from transformer.base_transformer import BaseTransformer

from utils.privateai_rest_api_scrubber import BatchScrubberPrivateAIRESTAPI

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
        self.scrub_columns = config.otherproperties.get("scrub_columns", [])
        self.enable_logging = enable_logging

        # Extract Private AI configuration
        url = config.otherproperties.get("privateai_url")
        if not url:
            raise ValueError("privateai_url is required in otherproperties")

        privateai_config = config.otherproperties.get("privateai_config", {})
        phone_region = config.otherproperties.get("privateai_phone_region", "US")
        max_retries = config.otherproperties.get("privateai_max_retries", 3)
        backoff_factor = config.otherproperties.get("privateai_backoff_factor", 2)

        # Initialize batch scrubber
        self.scrubber = BatchScrubberPrivateAIRESTAPI(
            url=url,
            config=privateai_config,
            backoff_factor=backoff_factor,
            phone_number_region=phone_region,
            max_retries=max_retries,
        )

        # Create UDF that wraps the batch scrubber
        def scrub_value(text):
            """UDF to scrub a single text value."""
            if text is None:
                return ""
            try:
                # Use batch API with single item
                result = self.scrubber.post(text=[text])
                return result[0] if result else ""
            except Exception as e:
                logger.error(f"Error scrubbing text: {str(e)}")
                return "[SCRUBBING ERROR]"

        self._scrub_udf = F.udf(scrub_value, "string")

    def _transform(self, df: DataFrame) -> DataFrame:
        """
        Apply Private AI batch scrubbing to configured columns.

        Args:
            df: Input DataFrame

        Returns:
            DataFrame with scrubbed columns
        """
        if not self.scrub_columns:
            if self.enable_logging:
                logger.info("No columns configured for Private AI batch scrubbing")
            return df

        if self.enable_logging:
            logger.info(
                f"Starting Private AI batch scrubbing for {len(self.scrub_columns)} columns"
            )

        for column in self.scrub_columns:
            if self.enable_logging:
                logger.info(f"Scrubbing column (Private AI batch): {column}")
            df = df.withColumn(column, self._scrub_udf(F.col(column)))

        if self.enable_logging:
            logger.info("Private AI batch scrubbing completed")

        return df
