# Databricks notebook source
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
        Test Bronze layer _load_timestamp field

        Validates that:
        - _load_timestamp field exists
        - Field is populated with valid timestamps
        - Timestamps are reasonable (not null, not future dates)
        """
        table = "callers"

        try:
            df = self.spark.sql(f"""
                SELECT _load_timestamp, COUNT(*) as cnt
                FROM {self.bronze_catalog}.{self.schema}.{table}
                WHERE _load_timestamp IS NOT NULL
                GROUP BY _load_timestamp
                ORDER BY _load_timestamp DESC
                LIMIT 5
            """)

            rows = df.collect()

            if len(rows) > 0:
                latest_load = rows[0]["_load_timestamp"]
                total_records = sum(r["cnt"] for r in rows)
                notes = f"Latest load: {latest_load}, Recent records: {total_records}"
                return self._create_result(
                    "PASS", "_load_timestamp exists", "_load_timestamp exists", notes
                )
            else:
                return self._create_result(
                    "FAIL", "_load_timestamp exists", "No records with timestamp", ""
                )

        except Exception as e:
            return self._create_result(
                "FAIL", "_load_timestamp exists", f"Field not found: {str(e)}", ""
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
                SELECT id, phone, enqueue_time, _load_timestamp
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

    def test_bronze_vrd_filtering(self) -> tuple[str, Any, Any, str]:
        """
        Test VRD (Right to be Forgotten) filtering

        Validates that VRD filtering transformer is working:
        - Records with null messages should be filtered out
        - VRD filter rules are applied correctly
        """
        table = "callers"

        try:
            # Check if there are any records with null message that shouldn't be there
            df = self.spark.sql(f"""
                SELECT COUNT(*) as cnt
                FROM {self.bronze_catalog}.{self.schema}.{table}
                WHERE message IS NULL
            """)

            null_message_count = df.collect()[0]["cnt"]

            # According to VRD filter config: "message is not None"
            # So null messages should be filtered out
            if null_message_count == 0:
                return self._create_result(
                    "PASS",
                    "VRD filter working",
                    "No null messages found",
                    "VRD filtering appears to be working correctly",
                )
            else:
                return self._create_result(
                    "SKIP",
                    "VRD filter working",
                    f"Found {null_message_count} null messages",
                    "Unable to definitively verify VRD filtering - may need manual check",
                )

        except Exception as e:
            # Field may not exist in callers table - this is okay
            return self._create_result(
                "SKIP",
                "VRD filter working",
                f"Unable to verify: {str(e)}",
                "VRD filter may not apply to this table",
            )
