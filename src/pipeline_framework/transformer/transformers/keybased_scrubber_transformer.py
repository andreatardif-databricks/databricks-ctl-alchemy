import logging

import pyspark.sql.functions as F
from config.pipeline_config import PipelineConfig
from pyspark.sql import DataFrame
from transformer.base_transformer import BaseTransformer

from utils.basic_scrubber import ScrubberBasedOnKeyWords

logger = logging.getLogger(__name__)


class KeyBasedScrubberTransformer(BaseTransformer):
    """
    Transformer that applies keyword-based scrubber
    (ScrubberBasedOnKeyWords) to a list of configured columns.
    """

    def __init__(self, config: PipelineConfig, enable_logging: bool = True):
        self.config = config
        self.scrub_columns = config.otherproperties.get("scrub_columns", [])
        self.enable_logging = enable_logging
        # Initialize keyword scrubber
        self.scrubber = ScrubberBasedOnKeyWords()

        # Wrap the scrubber in a Spark UDF
        def scrub_value(v):
            return self.scrubber.post(text=v)

        self._scrub_udf = F.udf(scrub_value, "string")

    def _transform(self, df: DataFrame) -> DataFrame:
        """Apply keyword scrubbing to selected DataFrame columns."""
        if not self.scrub_columns:
            if self.enable_logging:
                logger.info("No columns configured for keyword scrubbing")
            return df

        if self.enable_logging:
            logger.info(
                f"Starting keyword-based scrubbing for {len(self.scrub_columns)} columns"
            )

        for column in self.scrub_columns:
            if self.enable_logging:
                logger.info(f"Scrubbing column (keyword-based): {column}")
            df = df.withColumn(column, self._scrub_udf(F.col(column)))
        return df
