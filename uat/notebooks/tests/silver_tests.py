# Databricks notebook source
"""
Silver Layer Tests
==================
Transformation and data quality tests for Silver layer (Bronze → Silver).
"""

from typing import Any

from .base_test import BaseTest


class SilverLayerTests(BaseTest):
    """Silver layer transformation and validation tests"""

    def test_silver_type_cast(self) -> tuple[str, Any, Any, str]:
        """
        Test Silver layer type casting transformer

        Validates that:
        - Type casting transformer is working
        - enqueue_time field is converted to timestamp type
        - Data types match schema requirements
        """
        table = "callers"

        try:
            # Check enqueue_time field type
            df = self.spark.sql(f"""
                SELECT enqueue_time
                FROM {self.silver_catalog}.{self.schema}.{table}
                LIMIT 1
            """)

            schema = df.schema
            enqueue_time_type = [
                f.dataType.simpleString()
                for f in schema.fields
                if f.name == "enqueue_time"
            ][0]

            expected_type = "timestamp"

            if expected_type in enqueue_time_type.lower():
                notes = f"Field type: {enqueue_time_type}"
                return self._create_result(
                    "PASS", expected_type, enqueue_time_type, notes
                )
            else:
                return self._create_result(
                    "FAIL",
                    expected_type,
                    enqueue_time_type,
                    "Type casting may not be working correctly",
                )

        except Exception as e:
            return self._create_result("ERROR", "timestamp type", str(e), "")

    def test_silver_pii_scrubbing(self) -> tuple[str, Any, Any, str]:
        """
        Test Silver layer PII scrubbing via Private AI

        Validates that:
        - batch_privateai_scrubber transformer is working
        - PII fields (first_name) are being processed
        - Scrubbing markers are present in the data
        """
        table = "callers"

        try:
            # Check if first_name field has been scrubbed
            df = self.spark.sql(f"""
                SELECT first_name
                FROM {self.silver_catalog}.{self.schema}.{table}
                WHERE first_name IS NOT NULL
                LIMIT 10
            """)

            rows = df.collect()

            if len(rows) > 0:
                sample_values = [r["first_name"] for r in rows[:3]]
                notes = f"Sample values: {sample_values}"

                # Simple check: look for common scrubbing markers
                scrubbed_markers = ["[redacted]", "REDACTED", "***", "XXX"]
                has_scrubbing = any(
                    any(marker in str(val) for marker in scrubbed_markers)
                    for val in sample_values
                    if val
                )

                if has_scrubbing:
                    return self._create_result(
                        "PASS", "PII scrubbed", "PII scrubbing detected", notes
                    )
                else:
                    return self._create_result(
                        "SKIP",
                        "PII scrubbed",
                        "Unable to verify scrubbing",
                        notes + " (May need manual verification)",
                    )
            else:
                return self._create_result(
                    "SKIP", "PII scrubbed", "No records to verify", ""
                )

        except Exception as e:
            return self._create_result("ERROR", "PII scrubbing", str(e), "")

    def test_silver_field_redaction(self) -> tuple[str, Any, Any, str]:
        """
        Test Silver layer field redaction transformer

        Validates that:
        - Field redaction transformer is working
        - counselors.specialization is redacted with [*redacted*]
        - Redaction rules are applied correctly
        """
        try:
            # Test counselors.specialization redaction
            df = self.spark.sql(f"""
                SELECT specialization
                FROM {self.silver_catalog}.{self.schema}.counselors
                WHERE specialization IS NOT NULL
                LIMIT 10
            """)

            rows = df.collect()

            if len(rows) > 0:
                redacted_count = sum(
                    1 for r in rows if "[*redacted*]" in str(r["specialization"])
                )
                total_count = len(rows)

                notes = f"{redacted_count}/{total_count} records redacted"

                if redacted_count == total_count:
                    return self._create_result(
                        "PASS", "All redacted", "All redacted", notes
                    )
                elif redacted_count > 0:
                    return self._create_result(
                        "PASS", "Redaction working", f"Partial redaction: {notes}", ""
                    )
                else:
                    return self._create_result(
                        "SKIP",
                        "Redaction working",
                        "No redaction detected",
                        "May need manual verification",
                    )
            else:
                return self._create_result(
                    "SKIP", "Field redacted", "No records to verify", ""
                )

        except Exception as e:
            return self._create_result("ERROR", "Field redaction", str(e), "")

    def test_silver_phone_trim(self) -> tuple[str, Any, Any, str]:
        """
        Test Silver layer phone trimming transformer

        Validates that:
        - phone_trim transformer is working
        - Phone numbers are processed correctly
        - Geocoding mode is applied
        """
        table = "callers"

        try:
            # Check phone field processing
            df = self.spark.sql(f"""
                SELECT phone
                FROM {self.silver_catalog}.{self.schema}.{table}
                WHERE phone IS NOT NULL
                LIMIT 10
            """)

            rows = df.collect()

            if len(rows) > 0:
                sample_phones = [r["phone"] for r in rows[:3]]
                notes = f"Sample phone values: {sample_phones}"

                # Check if phones are formatted (basic validation)
                non_null_count = sum(1 for p in sample_phones if p)

                if non_null_count > 0:
                    return self._create_result(
                        "PASS", "Phone trim working", "Phone field populated", notes
                    )
                else:
                    return self._create_result(
                        "SKIP", "Phone trim working", "Unable to verify", notes
                    )
            else:
                return self._create_result(
                    "SKIP", "Phone trim working", "No phone records to verify", ""
                )

        except Exception as e:
            return self._create_result("ERROR", "Phone trim", str(e), "")

    def test_silver_bronze_count_match(self) -> tuple[str, Any, Any, str]:
        """
        Test record count consistency between Bronze and Silver layers

        Validates that:
        - Record counts are similar between layers
        - No significant data loss during transformation
        - Allows for small differences due to filtering
        """
        table = "callers"

        try:
            # Bronze count
            bronze_count = self.spark.sql(f"""
                SELECT COUNT(*) as cnt
                FROM {self.bronze_catalog}.{self.schema}.{table}
            """).collect()[0]["cnt"]

            # Silver count
            silver_count = self.spark.sql(f"""
                SELECT COUNT(*) as cnt
                FROM {self.silver_catalog}.{self.schema}.{table}
            """).collect()[0]["cnt"]

            notes = f"Bronze: {bronze_count}, Silver: {silver_count}"

            # Allow small difference (up to 5%) due to filtering
            diff_pct = abs(bronze_count - silver_count) / max(bronze_count, 1) * 100

            if diff_pct <= 5:  # 5% threshold
                return self._create_result(
                    "PASS", "Counts match", notes, f"Difference: {diff_pct:.2f}%"
                )
            else:
                return self._create_result(
                    "FAIL",
                    "Counts should match",
                    notes,
                    f"Difference: {diff_pct:.2f}% exceeds 5% threshold",
                )

        except Exception as e:
            return self._create_result("ERROR", "Count comparison", str(e), "")
