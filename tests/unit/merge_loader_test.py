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
def sample_data_10k(spark: SparkSession):
    """Generate 10k sample records for testing"""
    base_time = datetime(2024, 1, 1, 0, 0, 0)
    data = [
        (
            i,
            f"user_{i % 1000}",
            f"session_{i}",
            base_time + timedelta(seconds=i),
            f"message_{i}",
        )
        for i in range(10000)
    ]
    return spark.createDataFrame(
        data, ["id", "user_id", "session_id", "enqueue_time", "message"]
    )


@pytest.fixture
def duplicate_data_10k(spark: SparkSession):
    """Generate 10k records with duplicates to test deduplication"""
    base_time = datetime(2024, 1, 1, 0, 0, 0)
    data = []

    # Create 10k records where every ID appears twice with different timestamps
    for i in range(5000):
        # Older version
        data.append(
            (
                i,
                f"user_{i % 1000}",
                f"session_{i}",
                base_time + timedelta(seconds=i),
                f"old_message_{i}",
            )
        )
        # Newer version (should win in merge)
        data.append(
            (
                i,
                f"user_{i % 1000}",
                f"session_{i}",
                base_time + timedelta(seconds=i + 5000),
                f"new_message_{i}",
            )
        )

    return spark.createDataFrame(
        data, ["id", "user_id", "session_id", "enqueue_time", "message"]
    )


@pytest.fixture
def expected_deduped_data_10k(spark: SparkSession):
    """Expected result after deduplication - only newer versions"""
    base_time = datetime(2024, 1, 1, 0, 0, 0)
    data = [
        (
            i,
            f"user_{i % 1000}",
            f"session_{i}",
            base_time + timedelta(seconds=i + 5000),
            f"new_message_{i}",
        )
        for i in range(5000)
    ]
    return spark.createDataFrame(
        data, ["id", "user_id", "session_id", "enqueue_time", "message"]
    )


def test_10k_records_data_integrity(sample_data_10k):
    """Test that 10k sample records are generated correctly.

    Validates:
    - Fixture generates exactly 10,000 records
    - All expected columns are present (id, user_id, session_id, enqueue_time, message)
    - All IDs are unique (10k distinct values)
    - Data distribution is correct (10k records across 1k users)
    - This ensures test fixtures are properly structured for subsequent tests
    """
    assert sample_data_10k.count() == 10000
    assert sample_data_10k.schema.fieldNames() == [
        "id",
        "user_id",
        "session_id",
        "enqueue_time",
        "message",
    ]

    # Verify ID uniqueness
    distinct_ids = sample_data_10k.select("id").distinct().count()
    assert distinct_ids == 10000

    # Verify data distribution
    user_count = sample_data_10k.select("user_id").distinct().count()
    assert user_count == 1000  # 10k records distributed across 1k users


def test_10k_records_with_duplicates(duplicate_data_10k):
    """Test that duplicate dataset is generated correctly.

    Validates:
    - Fixture generates 10,000 total records with intentional duplicates
    - 5,000 unique IDs, each appearing exactly twice
    - Every ID has an old version and a new version (different timestamps)
    - This simulates real-world CDC scenarios where updates create duplicates
    - Prepares data for testing deduplication logic
    """
    assert duplicate_data_10k.count() == 10000  # 5k unique IDs, each appearing twice

    # Verify each ID appears exactly twice
    id_counts = duplicate_data_10k.groupBy("id").count()
    assert id_counts.filter("count != 2").count() == 0

    # Verify distinct IDs
    distinct_ids = duplicate_data_10k.select("id").distinct().count()
    assert distinct_ids == 5000


def test_deduplication_logic_with_10k_records(
    duplicate_data_10k, expected_deduped_data_10k, spark: SparkSession
):
    """Test deduplication logic using window functions on 10k records.

    This simulates the expected behavior of CDC apply_changes:
    - Partitions by primary key (id)
    - Orders by sequence_by column DESC (latest first)
    - Keeps only the newest record for each key
    - Results in 5,000 unique records from 10,000 duplicates
    """
    from pyspark.sql import Window
    from pyspark.sql.functions import desc, row_number

    # Simulate what CDC merge does: keep latest record based on sequence_by
    window_spec = Window.partitionBy("id").orderBy(desc("enqueue_time"))
    deduped = (
        duplicate_data_10k.withColumn("rn", row_number().over(window_spec))
        .filter("rn = 1")
        .drop("rn")
    )

    # Should have 5000 records after dedup
    assert deduped.count() == 5000

    # Verify deduped data matches expected (newer messages)
    assert_df_equality(
        deduped.orderBy("id"),
        expected_deduped_data_10k.orderBy("id"),
        ignore_nullable=True,
    )
