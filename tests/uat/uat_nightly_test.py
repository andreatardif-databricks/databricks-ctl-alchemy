"""
UAT Nightly Tests — pytest wrapper
====================================
Wraps the UAT test runner so it can be executed by pytest in the
nightly CI cron job (.github/workflows/integration-tests.yml).

The UAT tests validate live data quality across Bronze and Silver layers
(record counts, freshness, ID consistency) and are designed to spot
deviations between scheduled pipeline runs.

Tests that require ``dbutils`` (e.g. S3 access) will gracefully degrade
to FAIL/SKIP since ``dbutils`` is only available inside Databricks
notebooks.  These are expected failures in CI and do not block the suite.
"""

import os
import sys
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from pyspark.sql import SparkSession

# Add the notebooks directory to sys.path so we can import the runner and test modules
_notebooks_dir = str(Path(__file__).parent / "notebooks")
if _notebooks_dir not in sys.path:
    sys.path.insert(0, _notebooks_dir)

from tests import BronzeLayerTests, SetupTests, SilverLayerTests  # noqa: E402


def _get_env() -> str:
    """Derive the short environment name (dev/stage/prod) from CI env vars."""
    workspace = os.getenv("DATABRICKS_WORKSPACE") or os.getenv(
        "DATABRICKS_CONFIG_PROFILE", "ctl-dev"
    )
    # Parse 'ctl-dev' → 'dev', 'ctl-stage' → 'stage', 'ctl-prod' → 'prod'
    if "-" in workspace:
        return workspace.split("-", 1)[1]
    return workspace


@pytest.fixture(scope="module")
def uat_env() -> str:
    return _get_env()


@pytest.fixture(scope="module")
def dbutils_mock():
    """Provide a mock dbutils — S3 access tests will degrade gracefully."""
    mock = MagicMock(name="dbutils")
    mock.fs.ls.side_effect = PermissionError(
        "dbutils is not available outside Databricks notebooks"
    )
    return mock


# ── Setup phase ───────────────────────────────────────────────────────────────


class TestSetupPhase:
    """Validate environment prerequisites (catalog access, tables)."""

    @pytest.fixture(autouse=True)
    def _init(self, spark: SparkSession, uat_env: str, dbutils_mock):
        self.tests = SetupTests(uat_env, spark, dbutils_mock)

    def test_catalog_permissions(self):
        status, *_ = self.tests.test_catalog_permissions()
        assert status == "PASS", f"Catalog permissions check failed: {_}"

    def test_tables_exist(self):
        status, *_ = self.tests.test_tables_exist()
        assert status == "PASS", f"Required tables missing: {_}"

    @pytest.mark.skip(
        reason="dbutils not available in CI — requires Databricks notebook"
    )
    def test_s3_access(self):
        status, *_ = self.tests.test_s3_access()
        assert status == "PASS", f"S3 access check failed: {_}"

    @pytest.mark.skip(reason="Private AI service not reachable from CI runner")
    def test_privateai_service(self):
        status, *_ = self.tests.test_privateai_service()
        assert status in ("PASS", "SKIP"), f"Private AI check failed: {_}"


# ── Bronze quality phase ──────────────────────────────────────────────────────


class TestBronzeQualityPhase:
    """Validate Bronze layer data quality (S3→Bronze ID consistency, no duplicates)."""

    @pytest.fixture(autouse=True)
    def _init(self, spark: SparkSession, uat_env: str, dbutils_mock):
        self.tests = BronzeLayerTests(uat_env, spark, dbutils_mock)

    def test_s3_to_bronze_id_comparison(self):
        status, *_ = self.tests.test_bronze_s3_to_bronze_id_comparison()
        assert status == "PASS", f"S3→Bronze ID comparison failed: {_}"

    def test_bronze_merge_no_duplicates(self):
        status, *_ = self.tests.test_bronze_merge_behavior()
        assert status == "PASS", f"Bronze merge duplicate check failed: {_}"


# ── Silver quality phase ──────────────────────────────────────────────────────


class TestSilverQualityPhase:
    """Validate Silver layer data quality (count consistency, freshness)."""

    @pytest.fixture(autouse=True)
    def _init(self, spark: SparkSession, uat_env: str, dbutils_mock):
        self.tests = SilverLayerTests(uat_env, spark, dbutils_mock)

    def test_bronze_silver_count_comparison(self):
        status, *_ = self.tests.test_silver_bronze_count_comparison()
        assert status == "PASS", f"Bronze↔Silver count variance >5%: {_}"

    def test_silver_data_freshness(self):
        status, *_ = self.tests.test_silver_data_freshness()
        assert status == "PASS", f"Silver data freshness >48h: {_}"
