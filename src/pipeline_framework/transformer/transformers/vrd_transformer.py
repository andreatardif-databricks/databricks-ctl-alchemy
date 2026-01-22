"""
VRD (Victory over Raw Data) transformer - filters out rows matching VRD criteria
"""

import logging

import pyspark.sql.functions as F
from config.pipeline_config import PipelineConfig
from pyspark.sql import DataFrame
from transformer.base_transformer import BaseTransformer

logger = logging.getLogger(__name__)


class VRDTransformer(BaseTransformer):
    """
    Victory over Raw Data (VRD) transformer

    Filters out rows matching specified VRD criteria before storage.
    This is critical for GDPR/CCPA "right to be forgotten" compliance.

    Example configuration in YAML:
        vrd_filters:
          - message: "F.col('message').contains('VRD_DELETE')"
          - user_id: "F.col('user_id').isin(['deleted_user_1', 'deleted_user_2'])"
    """

    def __init__(
        self,
        config: PipelineConfig,
        transformer_config: list = None,
        enable_logging: bool = True,
    ):
        """
        Initialize VRD transformer

        Args:
            config: PipelineConfig containing vrd_filters configuration
            enable_logging: If False, disables logging and count operations for performance.
                          Useful in test environments. Defaults to True.
        """
        self.config = config
        self.vrd_filters = transformer_config
        self.table = config.table
        self.enable_logging = enable_logging

    def _transform(self, df: DataFrame) -> DataFrame:
        """
        Apply VRD filters to remove matching rows

        Args:
            df: Input DataFrame

        Returns:
            DataFrame with VRD-filtered rows removed
        """
        if not self.vrd_filters:
            if self.enable_logging:
                logger.info(f"No VRD filters configured for table {self.table}")
            return df

        if self.enable_logging:
            logger.info(f"Filtering out rows for {self.table}")

        for filter_config in self.vrd_filters:
            for col_name, filter_expr in filter_config.items():
                if self.enable_logging:
                    logger.info(f"  Column: {col_name}, Expression: {filter_expr}")
                    # pre_count = df.count()

                # Apply filter - remove rows matching the expression
                # Use ~eval to negate the condition (keep rows that DON'T match)
                # Provide controlled namespace with only F and df to limit eval scope
                df = df.filter(
                    ~eval(filter_expr, {"__builtins__": {}}, {"F": F, "df": df})  # noqa: S307
                )

                # if self.enable_logging:
                #     post_count = df.count()
                #     logger.info(f"  Removed rows: {pre_count - post_count}")

        return df
