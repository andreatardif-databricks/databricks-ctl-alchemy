"""
VRD (Victory over Raw Data) transformer - filters out rows matching VRD criteria.
Critical for GDPR/CCPA "right to be forgotten" compliance.
"""

import logging

import pyspark.sql.functions as F
from pyspark.sql import DataFrame

from transformers import BaseTransformer

logger = logging.getLogger(__name__)


class VRDTransformer(BaseTransformer):
    """
    Filters out rows matching specified VRD criteria before storage.

    Example configuration in YAML:
        vrd_filters:
          - message: "F.col('message').contains('VRD_DELETE')"
          - user_id: "F.col('user_id').isin(['deleted_user_1', 'deleted_user_2'])"
    """

    def __init__(self, config, enable_logging: bool = True):
        self.config = config
        self.vrd_filters = config.vrd_filter_config
        self.table = config.table
        self.enable_logging = enable_logging

    def _transform(self, df: DataFrame) -> DataFrame:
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

                df = df.filter(
                    ~eval(filter_expr, {"__builtins__": {}}, {"F": F, "df": df})  # noqa: S307
                )

        return df
