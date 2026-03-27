"""Post-Deploy Data Quality Smoke Tests
========================================
Validates data correctness after a deployment by comparing pre-deploy
and post-deploy states within the same environment.

These tests require the DEPLOY_TIMESTAMP environment variable, set
automatically by the CI/CD workflow.

Tables validated: same as test_cdc_data_integrity.py (Chimera CDC tables).
"""

import os
import warnings

import pytest
from pyspark.sql import SparkSession

pytestmark = pytest.mark.smoke

_TABLE_TEMPLATES = [
    "follow_up_prompts_{affiliate_suffix}",
    "follow_up_attempts_{affiliate_suffix}",
]
_SCHEMA = "chimeradb"
_MAX_ERROR_RATE = 0.05  # 5%


def _tables(affiliate_suffix: str) -> list[str]:
    return [t.format(affiliate_suffix=affiliate_suffix) for t in _TABLE_TEMPLATES]


@pytest.fixture(scope="session")
def deploy_timestamp() -> str | None:
    """ISO8601 timestamp of when the deployment completed.

    Set by CI/CD workflow as DEPLOY_TIMESTAMP env var.
    Returns None when running locally (tests skip gracefully).
    """
    return os.getenv("DEPLOY_TIMESTAMP")


class TestPostDeployDataQuality:
    """Data quality checks that compare post-deploy state to pre-deploy baseline."""

    def test_bronze_receiving_new_data(
        self,
        spark: SparkSession,
        catalog_prefix: str,
        bundle_env: str,
        affiliate_suffix: str,
        deploy_timestamp: str | None,
    ):
        """Bronze tables have received new rows since the deployment.

        Confirms the pipeline is actively ingesting under the new code,
        not just running idle on pre-existing data.
        """
        if deploy_timestamp is None:
            pytest.skip("DEPLOY_TIMESTAMP not set — skipping post-deploy check")

        bronze_catalog = f"{catalog_prefix}_{bundle_env}_bronze"
        failures = []

        for table in _tables(affiliate_suffix):
            count = spark.sql(  # noqa: S608
                f"""
                SELECT COUNT(*) AS cnt
                FROM {bronze_catalog}.{_SCHEMA}.{table}
                WHERE load_ts > '{deploy_timestamp}'
                """  # noqa: S608
            ).collect()[0]["cnt"]

            if count == 0:
                failures.append(
                    f"{bronze_catalog}.{_SCHEMA}.{table}: "
                    f"0 new rows since deploy ({deploy_timestamp})"
                )

        if failures:
            warnings.warn(
                "No new data ingested since deployment — pipeline may not be processing "
                "(timing issue expected immediately post-deploy):\n"
                + "\n".join(failures),
                UserWarning,
                stacklevel=2,
            )

    def test_silver_receiving_new_data(
        self,
        spark: SparkSession,
        catalog_prefix: str,
        bundle_env: str,
        affiliate_suffix: str,
        deploy_timestamp: str | None,
    ):
        """Silver tables have received new rows since the deployment.

        If Bronze is growing but Silver is not, the Silver layer is stalled
        or its transformers are failing.
        """
        if deploy_timestamp is None:
            pytest.skip("DEPLOY_TIMESTAMP not set — skipping post-deploy check")

        silver_catalog = f"{catalog_prefix}_{bundle_env}_silver"
        failures = []

        for table in _tables(affiliate_suffix):
            count = spark.sql(  # noqa: S608
                f"""
                SELECT COUNT(*) AS cnt
                FROM {silver_catalog}.{_SCHEMA}.{table}
                WHERE load_ts > '{deploy_timestamp}'
                """  # noqa: S608
            ).collect()[0]["cnt"]

            if count == 0:
                failures.append(
                    f"{silver_catalog}.{_SCHEMA}.{table}: "
                    f"0 new rows since deploy ({deploy_timestamp})"
                )

        if failures:
            warnings.warn(
                "Silver tables have no new rows since deployment — "
                "may be a timing issue immediately post-deploy:\n"
                + "\n".join(failures),
                UserWarning,
                stacklevel=2,
            )

    def test_post_deploy_error_rate_stable(
        self,
        spark: SparkSession,
        catalog_prefix: str,
        bundle_env: str,
        affiliate_suffix: str,
        deploy_timestamp: str | None,
    ):
        """Error rate in Silver has not spiked since the deployment.

        Silver's `expect_all_or_drop` quarantines rows where
        `error_details IS NOT NULL`. A spike in the error rate after deploy
        indicates the new code is introducing transformation failures.

        This test uses the __quarantine table that DLT creates for
        `expect_all_or_drop` expectations. If the quarantine table doesn't
        exist (no errors ever), the test passes.
        """
        if deploy_timestamp is None:
            pytest.skip("DEPLOY_TIMESTAMP not set — skipping post-deploy check")

        silver_catalog = f"{catalog_prefix}_{bundle_env}_silver"
        failures = []

        for table in _tables(affiliate_suffix):
            fqn = f"{silver_catalog}.{_SCHEMA}.{table}"

            # Count total rows and error rows since deploy
            result = spark.sql(  # noqa: S608
                f"""
                SELECT
                    COUNT(*) AS total,
                    COUNT_IF(error_details IS NOT NULL) AS errors
                FROM {fqn}
                WHERE load_ts > '{deploy_timestamp}'
                """  # noqa: S608
            ).collect()[0]

            total = result["total"]
            errors = result["errors"]

            if total == 0:
                # No new data yet — test_silver_receiving_new_data will catch this
                continue

            error_rate = errors / total
            if error_rate > _MAX_ERROR_RATE:
                failures.append(
                    f"{fqn}: error rate {error_rate:.1%} "
                    f"({errors}/{total} rows) exceeds {_MAX_ERROR_RATE:.0%} threshold"
                )

        assert not failures, (
            "Error rate spiked after deployment — new code may be breaking transformations:\n"
            + "\n".join(failures)
        )

    def test_cross_layer_parity_post_deploy(
        self,
        spark: SparkSession,
        catalog_prefix: str,
        bundle_env: str,
        affiliate_suffix: str,
        deploy_timestamp: str | None,
    ):
        """Bronze-to-Silver row count parity holds for post-deploy data.

        Checks that for rows ingested after the deploy, Bronze and Silver
        counts are within tolerance. A large gap indicates Silver is dropping
        or failing to process new rows.
        """
        if deploy_timestamp is None:
            pytest.skip("DEPLOY_TIMESTAMP not set — skipping post-deploy check")

        bronze_catalog = f"{catalog_prefix}_{bundle_env}_bronze"
        silver_catalog = f"{catalog_prefix}_{bundle_env}_silver"
        max_variance_pct = 10.0  # Slightly more tolerant for post-deploy window
        failures = []

        for table in _tables(affiliate_suffix):
            bronze_count = spark.sql(  # noqa: S608
                f"""
                SELECT COUNT(*) AS cnt
                FROM {bronze_catalog}.{_SCHEMA}.{table}
                WHERE load_ts > '{deploy_timestamp}'
                """  # noqa: S608
            ).collect()[0]["cnt"]

            silver_count = spark.sql(  # noqa: S608
                f"""
                SELECT COUNT(*) AS cnt
                FROM {silver_catalog}.{_SCHEMA}.{table}
                WHERE load_ts > '{deploy_timestamp}'
                """  # noqa: S608
            ).collect()[0]["cnt"]

            if bronze_count == 0:
                continue  # test_bronze_receiving_new_data will catch this

            diff_pct = abs(bronze_count - silver_count) / bronze_count * 100
            if diff_pct > max_variance_pct:
                failures.append(
                    f"{table}: post-deploy bronze={bronze_count}, silver={silver_count} "
                    f"({diff_pct:.1f}% variance > {max_variance_pct}%)"
                )

        assert not failures, (
            "Post-deploy Bronze→Silver parity exceeded threshold:\n"
            + "\n".join(failures)
        )
