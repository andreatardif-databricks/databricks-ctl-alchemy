import logging

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql.utils import AnalysisException

logger = logging.getLogger(__name__)


def is_table_exist(spark: SparkSession, table_full_name: str) -> bool:
    """
    checks if delta table exist
    :param spark:
    :param table_full_name:
    :return:
    """

    if spark is None:
        spark = SparkSession.getActiveSession()
    try:
        DeltaTable.forName(spark, table_full_name)
        result = True
    except AnalysisException:
        result = False
    return result
