"""
Base Test Classes and Utilities
================================
Common base classes and utilities for all UAT tests.
"""

from datetime import datetime
from typing import Any

from pyspark.sql import SparkSession


class TestResult:
    """Test result data class"""

    def __init__(
        self,
        test_name: str,
        phase: str,
        status: str,
        expected: Any = None,
        actual: Any = None,
        execution_time: float = 0.0,
        notes: str = "",
    ):
        self.test_name = test_name
        self.phase = phase
        self.status = status  # PASS, FAIL, SKIP, ERROR
        self.expected = expected
        self.actual = actual
        self.execution_time = execution_time
        self.notes = notes
        self.timestamp = datetime.now()

    def to_dict(self):
        return {
            "test_name": self.test_name,
            "phase": self.phase,
            "status": self.status,
            "expected": str(self.expected),
            "actual": str(self.actual),
            "execution_time": self.execution_time,
            "notes": self.notes,
            "timestamp": self.timestamp.isoformat(),
        }


class BaseTest:
    """Base class for all test categories"""

    def __init__(self, env: str, spark: SparkSession, dbutils=None):
        """
        Initialize base test

        Args:
            env: Environment name (dev/stage/prod)
            spark: SparkSession instance
            dbutils: Databricks utilities instance
        """
        normalized_env = "stage" if env == "stg" else env

        self.env = normalized_env
        self.spark = spark
        self.dbutils = dbutils

        # Environment configuration
        self.bronze_catalog = f"ctl_{normalized_env}_bronze"
        self.silver_catalog = f"ctl_{normalized_env}_silver"
        self.schema = "chimeradb"
        self.s3_path = "s3://redpanda-ingest-raw/dedryrun/public/"

    def _create_result(
        self, status: str, expected: Any = None, actual: Any = None, notes: str = ""
    ) -> tuple[str, Any, Any, str]:
        """
        Create a standardized test result tuple

        Args:
            status: Test status (PASS/FAIL/SKIP/ERROR)
            expected: Expected value
            actual: Actual value
            notes: Additional notes

        Returns:
            Tuple of (status, expected, actual, notes)
        """
        return (status, expected, actual, notes)
