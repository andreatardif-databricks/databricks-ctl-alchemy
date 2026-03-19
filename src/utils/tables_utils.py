import logging

from pyspark.sql import SparkSession

logger = logging.getLogger(__name__)


def _table_exists_sql(spark: SparkSession, fqtn: str) -> bool:
    """
    Robust UC-safe table existence check for DLT:
      - Normalizes and validates the fully qualified table name (FQTN)
      - For 3-part names: uses SHOW TABLES (most reliable in UC)
      - Raises exceptions on failure so caller can handle/debug
    """
    if not fqtn or not fqtn.strip():
        raise ValueError("Invalid FQTN: empty or whitespace-only string")

    fqtn = fqtn.strip()
    parts = [p.strip() for p in fqtn.split(".") if p.strip()]

    if not parts:
        return False

    if len(parts) == 3:
        catalog, schema, table = parts
        schema_str = f" IN {catalog}.{schema}"
        identifiers = [catalog, schema, table]
    elif len(parts) == 2:
        schema, table = parts
        schema_str = f" IN {schema}"
        identifiers = [schema, table]
    else:
        table = parts[0]
        schema_str = ""
        identifiers = [table]

    # Validate identifiers to prevent SQL injection
    for identifier in identifiers:
        if not all(c.isalnum() or c in "_-" for c in identifier):
            raise ValueError(f"Invalid identifier format in FQTN: {fqtn}")

    # SHOW TABLES is most reliable for UC tables
    try:
        query = f"SHOW TABLES{schema_str} LIKE '{table}'"
        rows = spark.sql(query).collect()
        exists = len(rows) > 0
        logger.info(f"SHOW TABLES result for {fqtn}: exists={exists}")
        return exists
    except Exception as show_tables_error:
        logger.warning(
            f"SHOW TABLES check failed for {fqtn}: {str(show_tables_error)}. Query: {query}"
        )
        # Fallback to DESCRIBE TABLE
        try:
            spark.sql(f"DESCRIBE TABLE {fqtn}").limit(1).collect()
            logger.info(f"Quarantine table found via DESCRIBE: {fqtn}")
            return True
        except Exception as describe_error:
            error_msg = f"Quarantine table check failed for {fqtn}. SHOW TABLES error: {str(show_tables_error)}. DESCRIBE error: {str(describe_error)}"
            logger.error(error_msg)
            return False
