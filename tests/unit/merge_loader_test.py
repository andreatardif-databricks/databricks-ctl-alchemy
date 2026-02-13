"""
Unit tests for Merge Loader deduplication logic.

NOTE: These tests validate deduplication behavior using PySpark window functions
to simulate what CDC apply_changes does. They do NOT test the actual Databricks
Delta Live Tables merge/upsert operations, which can only be validated through
integration tests in a live DLT pipeline.
"""

# ruff: noqa: S101, E402
import os
import sys
from datetime import datetime, timedelta

import pytest
from chispa.dataframe_comparer import assert_df_equality
from pyspark.sql import SparkSession

# Add pipeline_framework to path for imports
pipeline_framework_path = os.path.join(
    os.path.dirname(__file__), "..", "..", "src", "pipeline_framework"
)
sys.path.insert(0, pipeline_framework_path)


@pytest.fixture
def sample_data_1000(spark: SparkSession):
    """Generate 1000 sample records for testing"""
    base_time = datetime(2024, 1, 1, 0, 0, 0)
    data = [
        (
            i,
            f"user_{i % 100}",
            f"session_{i}",
            base_time + timedelta(seconds=i),
            f"message_{i}",
        )
        for i in range(1000)
    ]
    return spark.createDataFrame(
        data, ["id", "user_id", "session_id", "enqueue_time", "message"]
    )


@pytest.fixture
def duplicate_data_1000(spark: SparkSession):
    """Generate 1000 records with duplicates to test deduplication"""
    base_time = datetime(2024, 1, 1, 0, 0, 0)
    data = []

    # Create 1000 records where every ID appears twice with different timestamps
    for i in range(500):
        # Older version
        data.append(
            (
                i,
                f"user_{i % 100}",
                f"session_{i}",
                base_time + timedelta(seconds=i),
                f"old_message_{i}",
            )
        )
        # Newer version (should win in merge)
        data.append(
            (
                i,
                f"user_{i % 100}",
                f"session_{i}",
                base_time + timedelta(seconds=i + 500),
                f"new_message_{i}",
            )
        )

    return spark.createDataFrame(
        data, ["id", "user_id", "session_id", "enqueue_time", "message"]
    )


@pytest.fixture
def expected_deduped_data_1000(spark: SparkSession):
    """Expected result after deduplication - only newer versions"""
    base_time = datetime(2024, 1, 1, 0, 0, 0)
    data = [
        (
            i,
            f"user_{i % 100}",
            f"session_{i}",
            base_time + timedelta(seconds=i + 500),
            f"new_message_{i}",
        )
        for i in range(500)
    ]
    return spark.createDataFrame(
        data, ["id", "user_id", "session_id", "enqueue_time", "message"]
    )


def test_deduplication_logic_with_1000_records(
    duplicate_data_1000, expected_deduped_data_1000, spark: SparkSession
):
    """Test deduplication logic using window functions on 1000 records.

    This simulates the expected behavior of CDC apply_changes:
    - Partitions by primary key (id)
    - Orders by sequence_by column DESC (latest first)
    - Keeps only the newest record for each key
    - Results in 500 unique records from 1,000 duplicates
    """
    from pyspark.sql import Window
    from pyspark.sql.functions import desc, row_number

    # Simulate what CDC merge does: keep latest record based on sequence_by
    window_spec = Window.partitionBy("id").orderBy(desc("enqueue_time"))
    deduped = (
        duplicate_data_1000.withColumn("rn", row_number().over(window_spec))
        .filter("rn = 1")
        .drop("rn")
    )

    # Should have 500 records after dedup
    assert deduped.count() == 500

    # Verify deduped data matches expected (newer messages)
    assert_df_equality(
        deduped.orderBy("id"),
        expected_deduped_data_1000.orderBy("id"),
        ignore_nullable=True,
    )
