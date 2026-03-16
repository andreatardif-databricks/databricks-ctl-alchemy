"""
Setup and Environment Tests
============================
Pre-test validation to ensure environment is correctly configured.
"""

from typing import Any

from .base_test import BaseTest


class SetupTests(BaseTest):
    """Pre-test setup and environment validation tests"""

    def test_catalog_permissions(self) -> tuple[str, Any, Any, str]:
        """Test Unity Catalog access permissions"""
        try:
            # Test Bronze catalog access
            bronze_tables = self.spark.sql(
                f"SHOW TABLES IN {self.bronze_catalog}.{self.schema}"
            ).collect()

            # Test Silver catalog access
            silver_tables = self.spark.sql(
                f"SHOW TABLES IN {self.silver_catalog}.{self.schema}"
            ).collect()

            bronze_count = len(bronze_tables)
            silver_count = len(silver_tables)

            notes = f"Bronze: {bronze_count} tables, Silver: {silver_count} tables"

            return self._create_result(
                "PASS", "Access granted", "Access granted", notes
            )

        except Exception as e:
            return self._create_result(
                "FAIL", "Access granted", "Access denied", str(e)
            )

    def test_s3_access(self) -> tuple[str, Any, Any, str]:
        """Test S3 bucket access permissions"""
        try:
            # Attempt to list S3 files
            files = self.dbutils.fs.ls(self.s3_path)

            file_count = len(files)
            notes = f"Found {file_count} files/folders in S3"

            return self._create_result(
                "PASS", "S3 accessible", f"Found {file_count} items", notes
            )

        except Exception as e:
            return self._create_result("FAIL", "S3 accessible", "Access denied", str(e))

    def test_tables_exist(self) -> tuple[str, Any, Any, str]:
        """Test that required tables exist in both layers"""
        required_tables = ["callers", "counselors", "queue_entries"]

        bronze_missing = []
        silver_missing = []

        for table in required_tables:
            try:
                query = (
                    f"SELECT 1 FROM {self.bronze_catalog}.{self.schema}.{table} LIMIT 1"  # noqa: S608
                )
                self.spark.sql(query)
            except Exception:
                bronze_missing.append(table)

            try:
                query = (
                    f"SELECT 1 FROM {self.silver_catalog}.{self.schema}.{table} LIMIT 1"  # noqa: S608
                )
                self.spark.sql(query)
            except Exception:
                silver_missing.append(table)

        if not bronze_missing and not silver_missing:
            notes = "All required tables exist in both layers"
            return self._create_result(
                "PASS", "All tables exist", "All tables exist", notes
            )
        else:
            notes = (
                f"Bronze missing: {bronze_missing}, Silver missing: {silver_missing}"
            )
            return self._create_result(
                "FAIL", "All tables exist", "Missing tables", notes
            )

    def test_privateai_service(self) -> tuple[str, Any, Any, str]:
        """Test Private AI service connectivity"""
        try:
            import requests

            # Private AI URL from config
            privateai_url = (
                f"https://private-ai.private.ctl-{self.env}.ctlinternal.org:443"
            )

            # Simple health check
            response = requests.get(f"{privateai_url}/health", timeout=5)

            if response.status_code == 200:
                return self._create_result(
                    "PASS",
                    "Service accessible",
                    f"Status: {response.status_code}",
                    "Private AI service is healthy",
                )
            else:
                return self._create_result(
                    "FAIL",
                    "Status 200",
                    f"Status: {response.status_code}",
                    f"Unexpected status code: {response.status_code}",
                )

        except Exception as e:
            return self._create_result(
                "SKIP",
                "Service accessible",
                f"Cannot verify: {str(e)}",
                "Service check skipped - may need VPN/network access",
            )
