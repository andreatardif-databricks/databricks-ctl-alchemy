"""CDC Data Integrity Smoke Tests
==================================
Validates CDC pipeline correctness against live tables in the target
environment after a stage deployment.

Tests are intentionally lightweight — they query existing table state rather
than triggering new pipeline runs.

Tables validated (with affiliate_suffix resolved per environment):
  - follow_up_prompts_{affiliate_suffix}   (e.g. follow_up_prompts_ctl on stage)
  - follow_up_attempts_{affiliate_suffix}

Catalogs follow the convention: {catalog_prefix}_{bundle_env}_{layer}
  - Stage bronze: ctl_stage_bronze.chimeradb
  - Stage silver: ctl_stage_silver.chimeradb
"""

from datetime import UTC, datetime

import pytest
from pyspark.sql import SparkSession

pytestmark = pytest.mark.smoke

# Table name templates — {affiliate_suffix} is resolved at runtime via fixture.
# Mirrors the table definitions in pipelines/chimera/tables.conf.
_TABLE_TEMPLATES = [
    "follow_up_prompts_{affiliate_suffix}",
    "follow_up_attempts_{affiliate_suffix}",
]

_SCHEMA = "chimeradb"
_MAX_BRONZE_SILVER_VARIANCE_PCT = 5.0
_MAX_FRESHNESS_HOURS = 48


def _tables(affiliate_suffix: str) -> list[str]:
    return [t.format(affiliate_suffix=affiliate_suffix) for t in _TABLE_TEMPLATES]


class TestCDCDataIntegrity:
    def test_bronze_tables_have_rows(
        self,
        spark: SparkSession,
        catalog_prefix: str,
        bundle_env: str,
        affiliate_suffix: str,
    ):
        """Bronze CDC tables exist and contain data after pipeline deployment."""
        bronze_catalog = f"{catalog_prefix}_{bundle_env}_bronze"
        failures = []

        for table in _tables(affiliate_suffix):
            count = spark.sql(  # noqa: S608
                f"SELECT COUNT(*) AS cnt FROM {bronze_catalog}.{_SCHEMA}.{table}"  # noqa: S608
            ).collect()[0]["cnt"]

            if count == 0:
                failures.append(f"{bronze_catalog}.{_SCHEMA}.{table}: 0 rows")

        assert not failures, "Bronze tables are empty:\n" + "\n".join(failures)

    def test_bronze_no_duplicate_primary_keys(
        self,
        spark: SparkSession,
        catalog_prefix: str,
        bundle_env: str,
        affiliate_suffix: str,
    ):
        """Bronze tables have no duplicate IDs — CDC merge operation is working correctly.

        The Chimera pipeline uses AUTO CDC with `id` as the primary key.
        Duplicates indicate a broken merge or misconfigured CDC flow.
        """
        bronze_catalog = f"{catalog_prefix}_{bundle_env}_bronze"
        failures = []

        for table in _tables(affiliate_suffix):
            duplicate_count = spark.sql(  # noqa: S608
                f"""
                SELECT COUNT(*) AS cnt
                FROM (
                    SELECT id
                    FROM {bronze_catalog}.{_SCHEMA}.{table}
                    GROUP BY id
                    HAVING COUNT(*) > 1
                )
                """  # noqa: S608
            ).collect()[0]["cnt"]

            if duplicate_count > 0:
                failures.append(
                    f"{bronze_catalog}.{_SCHEMA}.{table}: {duplicate_count} duplicate IDs"
                )

        assert not failures, (
            "CDC merge produced duplicate primary keys — merge loader may be misconfigured:\n"
            + "\n".join(failures)
        )

    def test_bronze_silver_count_parity(
        self,
        spark: SparkSession,
        catalog_prefix: str,
        bundle_env: str,
        affiliate_suffix: str,
    ):
        """Silver record counts are within 5% of bronze — no unexpected data loss in transformation.

        A larger variance may indicate a broken Silver CDC flow or a transformer
        dropping rows it shouldn't.
        """
        bronze_catalog = f"{catalog_prefix}_{bundle_env}_bronze"
        silver_catalog = f"{catalog_prefix}_{bundle_env}_silver"
        failures = []

        for table in _tables(affiliate_suffix):
            bronze_count = spark.sql(  # noqa: S608
                f"SELECT COUNT(*) AS cnt FROM {bronze_catalog}.{_SCHEMA}.{table}"  # noqa: S608
            ).collect()[0]["cnt"]

            silver_count = spark.sql(  # noqa: S608
                f"SELECT COUNT(*) AS cnt FROM {silver_catalog}.{_SCHEMA}.{table}"  # noqa: S608
            ).collect()[0]["cnt"]

            if bronze_count == 0:
                failures.append(f"{table}: bronze is empty, cannot compute parity")
                continue

            diff_pct = abs(bronze_count - silver_count) / bronze_count * 100
            if diff_pct > _MAX_BRONZE_SILVER_VARIANCE_PCT:
                failures.append(
                    f"{table}: bronze={bronze_count}, silver={silver_count} "
                    f"({diff_pct:.1f}% variance > {_MAX_BRONZE_SILVER_VARIANCE_PCT}%)"
                )

        assert not failures, (
            "Bronze→Silver count parity exceeded threshold:\n" + "\n".join(failures)
        )

    def test_silver_data_freshness(
        self,
        spark: SparkSession,
        catalog_prefix: str,
        bundle_env: str,
        affiliate_suffix: str,
    ):
        """Silver tables have been updated within the last 48 hours.

        Validates the `load_ts` column written by the load_timestamp transformer.
        Stale data indicates the Silver pipeline is not running or has stalled.
        """
        silver_catalog = f"{catalog_prefix}_{bundle_env}_silver"
        failures = []

        for table in _tables(affiliate_suffix):
            result = spark.sql(  # noqa: S608
                f"SELECT MAX(load_ts) AS latest_load FROM {silver_catalog}.{_SCHEMA}.{table}"  # noqa: S608
            ).collect()[0]["latest_load"]

            if result is None:
                failures.append(f"{table}: load_ts is null (table may be empty)")
                continue

            now = datetime.now(UTC)
            # pyspark Timestamp is a datetime; ensure timezone-aware for comparison
            latest = (
                result.replace(tzinfo=UTC)
                if result.tzinfo is None
                else result.astimezone(UTC)
            )
            age_hours = (now - latest).total_seconds() / 3600

            if age_hours > _MAX_FRESHNESS_HOURS:
                failures.append(
                    f"{table}: last load_ts is {age_hours:.1f}h ago "
                    f"(threshold: {_MAX_FRESHNESS_HOURS}h)"
                )

        assert not failures, (
            "Silver tables have stale data — pipeline may be stalled:\n"
            + "\n".join(failures)
        )
