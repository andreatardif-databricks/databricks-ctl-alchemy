import logging

import pyspark.sql.functions as F
from config.pipeline_config import PipelineConfig
from pyspark.sql import DataFrame
from pyspark.sql.types import ArrayType, StringType
from transformer.base_transformer import BaseTransformer

from utils.privateai_rest_api_scrubber import ScrubberPrivateAIRESTAPI

logger = logging.getLogger(__name__)


class BatchPrivateAIScrubberTransformer(BaseTransformer):
    """
    Transformer that applies PrivateAI REST API scrubbing in batch mode.
    Example YAML:
    -------------
    scrub_columns: ["message"]
    privateai_config:
        max_retries: 3
    batch_size: 100
    """

    def __init__(self, config: PipelineConfig, enable_logging: bool = True):
        self.config = config
        self.enable_logging = enable_logging
        # Columns to scrub
        self.scrub_columns = config.otherproperties.get("scrub_columns", [])
        # PrivateAI config block
        privateai_config = config.otherproperties.get("privateai_config", {})
        batch_size = config.otherproperties.get("batch_size", 100)
        # Instantiate actual PrivateAI batch scrubber
        self._scrubber = ScrubberPrivateAIRESTAPI(
            **privateai_config,
            request_client=None,  # injected in tests
        )
        self.batch_size = batch_size

        # ---- UDF definition (batch) ----
        def scrub_batch(values: list[str]) -> list[str]:
            """
            PrivateAI expects a list[str].
            Return a list[str] of same length.
            """
            return self._scrubber.post(text=values)

        # Wrap in a Spark UDF
        self._scrub_udf = F.udf(scrub_batch, ArrayType(StringType()))

    # =======================================================================
    # Transform Logic
    # =======================================================================
    def _transform(self, df: DataFrame) -> DataFrame:
        """
        1. Wrap each text field in an array
        2. Apply batch UDF → scrubs in batch
        3. Extract first element back to scalar
        """
        if not self.scrub_columns:
            if self.enable_logging:
                logger.info("No columns configured for batch scrubbing")
            return df
        for col in self.scrub_columns:
            if self.enable_logging:
                logger.info(f"Batch scrubbing column: {col}")
            # Step 1: wrap into array → ["original"]
            df = df.withColumn(col + "_arr", F.array(F.col(col)))
            # Step 2: apply batch scrub
            df = df.withColumn(col + "_arr", self._scrub_udf(F.col(col + "_arr")))
            # Step 3: unwrap: result[0]
            df = df.withColumn(col, F.col(col + "_arr")[0])
            # Cleanup temp column
            df = df.drop(col + "_arr")
        return df
