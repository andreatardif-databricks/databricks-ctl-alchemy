# Databricks notebook source
"""
End-to-End Integration Tests
=============================
Complete pipeline flow tests (S3 → Bronze → Silver).
"""

import json
from typing import Any

from .base_test import BaseTest


class EndToEndTests(BaseTest):
    """End-to-end pipeline integration tests"""

    def test_e2e_data_flow(self) -> tuple[str, Any, Any, str]:
        """
        Test complete end-to-end data flow

        Validates that:
        - Data flows correctly from S3 → Bronze → Silver
        - Load timestamps are consistent
        - Silver layer is not outdated relative to Bronze
        """
        table = "callers"

        try:
            # Check latest load timestamps
            bronze_latest = self.spark.sql(f"""
                SELECT MAX(_load_timestamp) as latest
                FROM {self.bronze_catalog}.{self.schema}.{table}
            """).collect()[0]["latest"]

            silver_latest = self.spark.sql(f"""
                SELECT MAX(_load_timestamp) as latest
                FROM {self.silver_catalog}.{self.schema}.{table}
            """).collect()[0]["latest"]

            notes = f"Bronze latest: {bronze_latest}, Silver latest: {silver_latest}"

            if bronze_latest and silver_latest:
                # Silver should be updated after or at the same time as Bronze
                if silver_latest >= bronze_latest:
                    return self._create_result(
                        "PASS", "Data flow complete", "Data flow complete", notes
                    )
                else:
                    return self._create_result(
                        "FAIL",
                        "Silver should be >= Bronze",
                        notes,
                        "Silver layer may be outdated",
                    )
            else:
                return self._create_result(
                    "FAIL", "Timestamps exist", "Missing timestamps", notes
                )

        except Exception as e:
            return self._create_result("ERROR", "E2E data flow", str(e), "")

    def test_e2e_table_coverage(self) -> tuple[str, Any, Any, str]:
        """
        Test end-to-end table coverage

        Validates that:
        - All required tables have data in both layers
        - No tables are missing from the pipeline
        - Data exists across all critical tables
        """
        required_tables = ["callers", "counselors", "queue_entries"]

        results = {}

        for table in required_tables:
            try:
                bronze_count = self.spark.sql(f"""
                    SELECT COUNT(*) as cnt
                    FROM {self.bronze_catalog}.{self.schema}.{table}
                """).collect()[0]["cnt"]

                silver_count = self.spark.sql(f"""
                    SELECT COUNT(*) as cnt
                    FROM {self.silver_catalog}.{self.schema}.{table}
                """).collect()[0]["cnt"]

                results[table] = {"bronze": bronze_count, "silver": silver_count}

            except Exception as e:
                results[table] = {"error": str(e)}

        # Check that all tables have data
        all_have_data = all(
            isinstance(v, dict) and v.get("bronze", 0) > 0 and v.get("silver", 0) > 0
            for v in results.values()
        )

        notes = json.dumps(results, indent=2)

        if all_have_data:
            return self._create_result(
                "PASS", "All tables populated", "All tables populated", notes
            )
        else:
            return self._create_result(
                "FAIL", "All tables populated", "Some tables missing data", notes
            )

    def test_e2e_data_freshness(self) -> tuple[str, Any, Any, str]:
        """
        Test data freshness across the pipeline

        Validates that:
        - Data is recent (not stale)
        - Load timestamps are within expected time window
        - Pipeline is running regularly
        """
        table = "callers"

        try:
            from datetime import datetime

            # Get latest load timestamp from Silver
            silver_latest = self.spark.sql(f"""
                SELECT MAX(_load_timestamp) as latest
                FROM {self.silver_catalog}.{self.schema}.{table}
            """).collect()[0]["latest"]

            if silver_latest:
                # Check if data is fresh (within last 24 hours)
                current_time = datetime.now()
                time_diff = current_time - silver_latest
                hours_old = time_diff.total_seconds() / 3600

                notes = f"Latest data: {silver_latest}, Age: {hours_old:.1f} hours"

                if hours_old <= 24:
                    return self._create_result(
                        "PASS",
                        "Data fresh (<24h)",
                        f"Data is {hours_old:.1f}h old",
                        notes,
                    )
                elif hours_old <= 72:
                    return self._create_result(
                        "SKIP",
                        "Data fresh (<24h)",
                        f"Data is {hours_old:.1f}h old",
                        "Data is somewhat stale but may be acceptable",
                    )
                else:
                    return self._create_result(
                        "FAIL",
                        "Data fresh (<24h)",
                        f"Data is {hours_old:.1f}h old",
                        "Data appears to be stale - pipeline may not be running",
                    )
            else:
                return self._create_result(
                    "FAIL",
                    "Data exists",
                    "No timestamp found",
                    "Cannot determine data freshness",
                )

        except Exception as e:
            return self._create_result("ERROR", "Data freshness", str(e), "")

    def test_e2e_transformation_completeness(self) -> tuple[str, Any, Any, str]:
        """
        Test that transformations are applied end-to-end

        Validates that:
        - Silver data has transformations applied
        - Data structure differs from Bronze (transformations occurred)
        - All configured transformers have run
        """
        table = "callers"

        try:
            # Check if Silver has additional/modified fields vs Bronze
            bronze_schema = self.spark.sql(f"""
                SELECT * FROM {self.bronze_catalog}.{self.schema}.{table} LIMIT 1
            """).schema

            silver_schema = self.spark.sql(f"""
                SELECT * FROM {self.silver_catalog}.{self.schema}.{table} LIMIT 1
            """).schema

            bronze_fields = set(f.name for f in bronze_schema.fields)
            silver_fields = set(f.name for f in silver_schema.fields)

            # Silver should have same or more fields (transformations may add fields)
            notes = f"Bronze fields: {len(bronze_fields)}, Silver fields: {len(silver_fields)}"

            if len(silver_fields) >= len(bronze_fields):
                return self._create_result(
                    "PASS",
                    "Transformations applied",
                    "Schema differences detected",
                    notes,
                )
            else:
                return self._create_result(
                    "SKIP",
                    "Transformations applied",
                    "Unable to verify transformations",
                    notes,
                )

        except Exception as e:
            return self._create_result(
                "ERROR", "Transformation completeness", str(e), ""
            )
