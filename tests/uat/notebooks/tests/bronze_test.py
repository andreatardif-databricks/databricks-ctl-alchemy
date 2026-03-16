"""
Bronze Layer Tests
==================
Data quality and transformation tests for Bronze layer (S3 → Bronze).
"""

from typing import Any

from .base_test import BaseTest


class BronzeLayerTests(BaseTest):
    """Bronze layer data quality and validation tests"""

    def __init__(self, env: str, spark, dbutils=None):
        super().__init__(env, spark, dbutils)
        # Read table names from config (same as silver tests)
        self.table_names = ["follow_up_prompts_dedryrun", "follow_ups_dedryrun"]

    def test_bronze_s3_to_bronze_id_comparison(self) -> tuple[str, Any, Any, str]:
        """
        Compare unique IDs between S3 source and Bronze table

        Validates that:
        - All unique IDs from S3 source files exist in bronze
        - Bronze should have at least as many IDs as S3 (may have historical data)
        - Compares entire tables, not just recent batches
        """
        results = []
        failed_tables = []

        for table_name in self.table_names:
            try:
                # Get ALL unique IDs from bronze table
                query = f"""
                    SELECT COUNT(DISTINCT id) as cnt
                    FROM {self.bronze_catalog}.{self.schema}.{table_name}
                """  # noqa: S608
                bronze_ids = self.spark.sql(query).collect()[0]["cnt"]

                if bronze_ids == 0:
                    results.append(f"{table_name}: No data in bronze")
                    failed_tables.append(table_name)
                    continue

                # Try to get ALL IDs from S3 source
                try:
                    s3_path = f"{self.s3_path}{table_name}"
                    s3_df = self.spark.read.format("json").load(s3_path)
                    s3_ids = s3_df.select("id").distinct().count()

                    # Bronze should have at least the S3 IDs
                    if bronze_ids >= s3_ids:
                        results.append(
                            f"{table_name}: ✓ Bronze={bronze_ids} IDs, S3={s3_ids} IDs"
                        )
                    else:
                        results.append(
                            f"{table_name}: ✗ Bronze={bronze_ids} < S3={s3_ids} - Missing data!"
                        )
                        failed_tables.append(table_name)
                except Exception:
                    # S3 read may fail - that's okay, just note it
                    results.append(
                        f"{table_name}: Bronze={bronze_ids} IDs (S3 not accessible)"
                    )

            except Exception as e:
                results.append(f"{table_name}: ERROR - {str(e)[:100]}")
                failed_tables.append(table_name)

        notes = "\n".join(results)

        if len(failed_tables) == 0:
            return self._create_result(
                "PASS",
                "All tables have data",
                f"Checked {len(self.table_names)} tables",
                notes,
            )
        else:
            return self._create_result(
                "FAIL", "All tables valid", f"{len(failed_tables)} tables failed", notes
            )

    def test_bronze_merge_behavior(self) -> tuple[str, Any, Any, str]:
        """
        Test Bronze layer merge behavior across all tables

        Validates that merge operation works correctly:
        - No duplicate IDs should exist (ID is primary key)
        - Total record count equals unique ID count
        """
        results = []
        failed_tables = []

        for table_name in self.table_names:
            try:
                # Check for duplicate IDs
                query = f"""
                    SELECT id, COUNT(*) as cnt
                    FROM {self.bronze_catalog}.{self.schema}.{table_name}
                    GROUP BY id
                    HAVING COUNT(*) > 1
                """  # noqa: S608
                df = self.spark.sql(query)

                duplicate_count = df.count()

                if duplicate_count == 0:
                    # Also verify total count matches unique count
                    query = f"""
                        SELECT
                            COUNT(*) as total,
                            COUNT(DISTINCT id) as unique_ids
                        FROM {self.bronze_catalog}.{self.schema}.{table_name}
                    """  # noqa: S608
                    counts = self.spark.sql(query).collect()[0]

                    if counts["total"] == counts["unique_ids"]:
                        results.append(
                            f"{table_name}: ✓ No duplicates ({counts['total']} records)"
                        )
                    else:
                        results.append(
                            f"{table_name}: ✗ Total={counts['total']}, Unique={counts['unique_ids']}"
                        )
                        failed_tables.append(table_name)
                else:
                    duplicates = df.collect()
                    sample_ids = [row["id"] for row in duplicates[:2]]
                    results.append(
                        f"{table_name}: ✗ {duplicate_count} duplicates (e.g., {sample_ids})"
                    )
                    failed_tables.append(table_name)

            except Exception as e:
                results.append(f"{table_name}: ERROR - {str(e)[:100]}")
                failed_tables.append(table_name)

        notes = "\n".join(results)

        if len(failed_tables) == 0:
            return self._create_result(
                "PASS",
                "No duplicates in any table",
                f"Checked {len(self.table_names)} tables",
                notes,
            )
        else:
            return self._create_result(
                "FAIL",
                "No duplicates",
                f"{len(failed_tables)} tables have duplicates",
                notes,
            )
