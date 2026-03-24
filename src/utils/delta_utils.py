import logging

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
        # Use SHOW TBLPROPERTIES (Delta metadata-only, no data scan) so that
        # Spark Connect's lazy execution doesn't give a false positive for
        # non-Delta tables. Raises AnalysisException if the table doesn't
        # exist or isn't a Delta table.
        spark.sql(f"SHOW TBLPROPERTIES {table_full_name}").collect()
        result = True
    except AnalysisException:
        result = False
    return result
