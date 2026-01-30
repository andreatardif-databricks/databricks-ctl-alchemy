"""
Silver Layer Tests
==================
Data quality tests for Silver layer (Bronze → Silver).
"""

from datetime import datetime
from typing import Any

from .base_test import BaseTest


class SilverLayerTests(BaseTest):
    """Silver layer data quality validation tests"""

    def __init__(self, env: str, spark, dbutils=None):
        super().__init__(env, spark, dbutils)
        # Read table names from config (same as bronze tests)
        self.table_names = ["follow_up_prompts_dedryrun", "follow_ups_dedryrun"]

    def test_silver_bronze_count_comparison(self) -> tuple[str, Any, Any, str]:
        """
        Test record count consistency between Bronze and Silver layers across all tables

        Validates that:
        - Record counts are similar between bronze and silver
        - No significant data loss during transformation pipeline
        - Allows for acceptable variance (< 5%) due to filtering
        """
        results = []
        failed_tables = []

        for table_name in self.table_names:
            try:
                # Bronze count
                query_bronze = f"""
                    SELECT COUNT(*) as cnt
                    FROM {self.bronze_catalog}.{self.schema}.{table_name}
                """  # noqa: S608
                bronze_count = self.spark.sql(query_bronze).collect()[0]["cnt"]

                # Silver count
                query_silver = f"""
                    SELECT COUNT(*) as cnt
                    FROM {self.silver_catalog}.{self.schema}.{table_name}
                """  # noqa: S608
                silver_count = self.spark.sql(query_silver).collect()[0]["cnt"]

                # Calculate difference percentage
                if bronze_count > 0:
                    diff_pct = abs(bronze_count - silver_count) / bronze_count * 100
                else:
                    diff_pct = 0 if silver_count == 0 else 100

                # Allow up to 5% variance
                if diff_pct <= 5:
                    results.append(
                        f"{table_name}: ✓ Bronze={bronze_count}, Silver={silver_count} ({diff_pct:.2f}%)"
                    )
                else:
                    results.append(
                        f"{table_name}: ✗ Bronze={bronze_count}, Silver={silver_count} ({diff_pct:.2f}% variance)"
                    )
                    failed_tables.append(table_name)

            except Exception as e:
                results.append(f"{table_name}: ERROR - {str(e)[:100]}")
                failed_tables.append(table_name)

        notes = "\n".join(results)

        if len(failed_tables) == 0:
            return self._create_result(
                "PASS",
                "All tables within 5% variance",
                f"Checked {len(self.table_names)} tables",
                notes,
            )
        else:
            return self._create_result(
                "FAIL",
                "Counts should match",
                f"{len(failed_tables)} tables exceed 5% variance",
                notes,
            )

    def test_silver_data_freshness(self) -> tuple[str, Any, Any, str]:
        """
        Test data freshness in Silver layer across all tables

        Validates that:
        - Most recent load_ts is recent (within last 48 hours)
        - Silver tables are being updated regularly
        - No stale data sitting in silver layer
        """
        results = []
        stale_tables = []
        threshold_hours = 48

        for table_name in self.table_names:
            try:
                # Get the most recent load_ts
                query = f"""
                    SELECT MAX(load_ts) as latest
                    FROM {self.silver_catalog}.{self.schema}.{table_name}
                """  # noqa: S608
                latest = self.spark.sql(query).collect()[0]["latest"]

                if latest is None:
                    results.append(f"{table_name}: ✗ No data (load_ts is null)")
                    stale_tables.append(table_name)
                    continue

                # Calculate age in hours
                now = datetime.now()
                age_hours = (now - latest).total_seconds() / 3600

                if age_hours <= threshold_hours:
                    results.append(f"{table_name}: ✓ Fresh ({age_hours:.1f}h old)")
                else:
                    results.append(
                        f"{table_name}: ✗ Stale ({age_hours:.1f}h old, exceeds {threshold_hours}h)"
                    )
                    stale_tables.append(table_name)

            except Exception as e:
                results.append(f"{table_name}: ERROR - {str(e)[:100]}")
                stale_tables.append(table_name)

        notes = "\n".join(results)

        if len(stale_tables) == 0:
            return self._create_result(
                "PASS",
                f"All tables fresh (< {threshold_hours}h)",
                f"Checked {len(self.table_names)} tables",
                notes,
            )
        else:
            return self._create_result(
                "FAIL",
                "Data should be fresh",
                f"{len(stale_tables)} tables are stale or empty",
                notes,
            )
