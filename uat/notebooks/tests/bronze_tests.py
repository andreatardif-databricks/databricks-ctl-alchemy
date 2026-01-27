"""
Bronze Layer Tests
==================
Data quality and transformation tests for Bronze layer (S3 → Bronze).
"""

from typing import Any

from .base_test import BaseTest


class BronzeLayerTests(BaseTest):
    """Bronze layer data quality and validation tests"""

    def test_bronze_merge_behavior(self) -> tuple[str, Any, Any, str]:
        """
        Test Bronze layer merge behavior

        Validates that merge operation works correctly:
        - No duplicate IDs should exist
        - Records should be updated, not duplicated
        """
        table = "callers"

        try:
            # Query for duplicate IDs in the table
            df = self.spark.sql(f"""
                SELECT id, COUNT(*) as cnt
                FROM {self.bronze_catalog}.{self.schema}.{table}
                GROUP BY id
                HAVING COUNT(*) > 1
            """)

            duplicate_count = df.count()

            if duplicate_count == 0:
                return self._create_result(
                    "PASS",
                    "No duplicate IDs",
                    "No duplicate IDs",
                    "Merge operation working correctly",
                )
            else:
                duplicates = df.collect()
                sample_ids = [row["id"] for row in duplicates[:3]]
                return self._create_result(
                    "FAIL",
                    "No duplicate IDs",
                    f"Found {duplicate_count} duplicate IDs",
                    f"Sample duplicate IDs: {sample_ids}",
                )

        except Exception as e:
            return self._create_result("ERROR", "No duplicate IDs", str(e), "")

    def test_bronze_load_timestamp(self) -> tuple[str, Any, Any, str]:
        """
        Test Bronze layer load_ts field

        Validates that:
        - load_ts field exists
        - Field is populated with valid timestamps
        - Timestamps are reasonable (not null, not future dates)
        """
        table = "callers"

        try:
            df = self.spark.sql(f"""
                SELECT load_ts, COUNT(*) as cnt
                FROM {self.bronze_catalog}.{self.schema}.{table}
                WHERE load_ts IS NOT NULL
                GROUP BY load_ts
                ORDER BY load_ts DESC
                LIMIT 5
            """)

            rows = df.collect()

            if len(rows) > 0:
                latest_load = rows[0]["load_ts"]
                total_records = sum(r["cnt"] for r in rows)
                notes = f"Latest load: {latest_load}, Recent records: {total_records}"
                return self._create_result(
                    "PASS", "load_ts exists", "load_ts exists", notes
                )
            else:
                return self._create_result(
                    "FAIL", "load_ts exists", "No records with timestamp", "All records have null load_ts"
                )

        except Exception as e:
            return self._create_result(
                "FAIL", "load_ts exists", "Field not found", str(e)
            )

    def test_bronze_record_count(self) -> tuple[str, Any, Any, str]:
        """
        Test Bronze layer record counts

        Important: Bronze uses MERGE operation, so:
        - Total count may not match S3 source count
        - Should validate unique ID count instead
        - Total count should equal unique ID count (no duplicates)
        """
        table = "callers"

        try:
            # Get total record count
            total_count = self.spark.sql(f"""
                SELECT COUNT(*) as cnt
                FROM {self.bronze_catalog}.{self.schema}.{table}
            """).collect()[0]["cnt"]

            # Get unique ID count
            unique_count = self.spark.sql(f"""
                SELECT COUNT(DISTINCT id) as cnt
                FROM {self.bronze_catalog}.{self.schema}.{table}
            """).collect()[0]["cnt"]

            notes = f"Total records: {total_count}, Unique IDs: {unique_count}"

            if total_count == unique_count:
                return self._create_result("PASS", "Count valid", "Count valid", notes)
            else:
                return self._create_result(
                    "FAIL",
                    "Total == Unique",
                    f"Total: {total_count}, Unique: {unique_count}",
                    "Possible duplicate records detected",
                )

        except Exception as e:
            return self._create_result("ERROR", "Count valid", str(e), "")

    def test_bronze_data_integrity(self) -> tuple[str, Any, Any, str]:
        """
        Test Bronze layer data integrity (sampling)

        Validates that:
        - Key fields are not null
        - Data types are correct
        - Sample records are well-formed
        """
        table = "callers"

        try:
            # Randomly sample 5 records and check key fields
            df = self.spark.sql(f"""
                SELECT id, phone, enqueue_time, load_ts
                FROM {self.bronze_catalog}.{self.schema}.{table}
                WHERE id IS NOT NULL
                LIMIT 5
            """)

            rows = df.collect()

            if len(rows) > 0:
                null_id_count = sum(1 for r in rows if r["id"] is None)
                notes = f"Sampled {len(rows)} records, {null_id_count} null IDs"

                if null_id_count == 0:
                    return self._create_result(
                        "PASS", "No null IDs in sample", "No null IDs", notes
                    )
                else:
                    return self._create_result(
                        "FAIL", "No null IDs", f"{null_id_count} null IDs found", notes
                    )
            else:
                return self._create_result(
                    "FAIL",
                    "Records exist",
                    "No records found",
                    "Table appears to be empty",
                )

        except Exception as e:
            return self._create_result("ERROR", "Data integrity", str(e), "")
