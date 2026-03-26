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
    except Exception as exc:
        # Spark Connect raises gRPC errors instead of AnalysisException
        # for TABLE_OR_VIEW_NOT_FOUND — treat as table not existing
        if "TABLE_OR_VIEW_NOT_FOUND" in str(exc):
            result = False
        else:
            raise
    return result
