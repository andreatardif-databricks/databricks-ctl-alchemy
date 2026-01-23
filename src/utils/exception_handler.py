# utils/error_handling.py
import datetime
from typing import Any

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

# ----- 1) Standard error schema -----
ERROR_STRUCT = T.StructType(
    [
        T.StructField("error_code", T.StringType(), False),
        T.StructField("transformer", T.StringType(), False),
        T.StructField("field", T.StringType(), False),
        T.StructField("error_message", T.StringType(), True),
        T.StructField("exception", T.StringType(), True),
        T.StructField(
            "timestamp", T.StringType(), False
        ),  # ISO8601 "YYYY-MM-DDTHH:MM:SSZ"
    ]
)


# The per-UDF result schema → we return both the new value and any new errors.
def result_struct(value_type: T.DataType) -> T.StructType:
    return T.StructType(
        [
            T.StructField("value", value_type, True),
            T.StructField("errors", T.ArrayType(ERROR_STRUCT), True),
        ]
    )


def _now_iso_utc_str() -> str:
    # Use UTC "Z" format to match your requirement
    return datetime.datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%SZ")


def build_error_dict(
    *,
    error_code: str,
    transformer: str,
    field: str,
    error_message: str | None,
    exception: BaseException | None,
) -> dict[str, Any]:
    exc_str = None
    if exception is not None:
        exc_type = type(exception).__name__
        exc_msg = str(exception)
        exc_str = f"{exc_type}: {exc_msg}" if exc_msg else exc_type

    return {
        "error_code": error_code,
        "transformer": transformer,
        "field": field,
        "error_message": error_message or "",
        "exception": exc_str,
        "timestamp": _now_iso_utc_str(),
    }


def error_struct_from_dict(err: dict[str, Any]) -> Column:
    """Create a Spark struct literal matching ERROR_STRUCT from a Python dict."""
    # Be resilient to missing keys (default to empty string)
    return F.struct(
        F.lit(err.get("error_code", "")).alias("error_code"),
        F.lit(err.get("transformer", "")).alias("transformer"),
        F.lit(err.get("field", "")).alias("field"),
        F.lit(err.get("error_message", "")).alias("error_message"),
        F.lit(err.get("exception")).alias("exception"),
        F.lit(err.get("timestamp", _now_iso_utc_str())).alias("timestamp"),
    )


def build_error_column(
    *,
    error_code: str,
    transformer: str,
    field: str,
    error_message: str | None,
    exception: BaseException | None,
) -> Column:
    """Directly build a Spark struct<ERROR_STRUCT> column."""
    return error_struct_from_dict(
        build_error_dict(
            error_code=error_code,
            transformer=transformer,
            field=field,
            error_message=error_message,
            exception=exception,
        )
    )


# ----- 3) Error accumulator helper -----
def append_errors(existing: Column, new_errors: Column) -> Column:
    """
    existing: array<ERROR_STRUCT> or null
    new_errors: array<ERROR_STRUCT> (possibly empty array), or null
    Returns merged array, or existing if new_errors is empty/null.
    """
    # if new_errors is null or empty -> keep existing
    return F.when(
        (new_errors.isNull()) | (F.size(new_errors) == 0), existing
    ).otherwise(
        F.when(existing.isNull(), new_errors).otherwise(F.concat(existing, new_errors))
    )


# Convenience to ensure the DF has an `error_details` column
def ensure_error_column(df: DataFrame) -> DataFrame:
    return df.withColumn(
        "error_details",
        F.when(
            F.col("error_details").isNull(), F.lit(None).cast(T.ArrayType(ERROR_STRUCT))
        ).otherwise(F.col("error_details")),
    )
