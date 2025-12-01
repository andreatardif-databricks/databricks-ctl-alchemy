
# schemas.py
from pyspark.sql.types import StructType, StringType, TimestampType

callers_schema = (StructType() \
    .add("id", StringType()) \
    .add("first_name", StringType()) \
    .add("last_name", StringType()) \
    .add("phone", StringType()) \
    .add("crisis_type", StringType()) \
    .add("status", StringType()) \
    .add("enqueue_time", TimestampType()) \
    .add("operation",StringType()) \
)