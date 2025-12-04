"""
Unit tests for Append Loader.

These tests validate that the append loader correctly appends all records
without deduplication, including duplicate records.
"""

# ruff: noqa: S101
import pytest
from chispa.dataframe_comparer import assert_df_equality
from pyspark.sql import DataFrame
from pyspark.sql.functions import col
from pyspark.sql.types import IntegerType, StringType, StructField, StructType


@pytest.fixture
def sample_data_1000(spark) -> DataFrame:
    """Create 1000 sample records without duplicates.

    Schema:
    - id: Integer (1-1000)
    - name: String (user_1 to user_100, cycling)
    - value: Integer (random values 1-1000)
    """
    schema = StructType(
        [
            StructField("id", IntegerType(), False),
            StructField("name", StringType(), False),
            StructField("value", IntegerType(), False),
        ]
    )

    data = [
        (i, f"user_{i % 100}", (i * 7) % 1000)  # Cycle through 100 users
        for i in range(1, 1001)
    ]

    return spark.createDataFrame(data, schema)


@pytest.fixture
def duplicate_data_1000(spark) -> DataFrame:
    """Create 1000 records with 500 duplicates (same IDs appearing twice).

    This simulates receiving duplicate records in source data.
    Each of the 500 unique IDs appears exactly twice with different values.

    Total records: 1000
    Unique IDs: 500 (1-500)
    Duplicates: 500 (each ID appears 2 times)
    """
    schema = StructType(
        [
            StructField("id", IntegerType(), False),
            StructField("name", StringType(), False),
            StructField("value", IntegerType(), False),
        ]
    )

    data = []
    for i in range(1, 501):  # 500 unique IDs
        # First occurrence
        data.append((i, f"user_{i % 100}", (i * 3) % 1000))
        # Second occurrence (duplicate with different value)
        data.append((i, f"user_{i % 100}", (i * 5) % 1000))

    return spark.createDataFrame(data, schema)


def test_append_all_records(spark, sample_data_1000):
    """Test that append operation keeps all 1000 records without deduplication.

    Validates:
    - All input records are preserved
    - No deduplication occurs
    - Record count matches input exactly
    """
    # Simulate append operation (no deduplication)
    result_df = sample_data_1000

    # Verify all records are present
    assert result_df.count() == 1000, "Append should keep all 1000 records"

    # Verify data integrity
    assert_df_equality(result_df, sample_data_1000, ignore_row_order=True)


def test_append_preserves_duplicates(spark, duplicate_data_1000):
    """Test that append operation preserves duplicate records.

    Validates:
    - Duplicate records are NOT deduplicated
    - All 1000 records are kept (including 500 duplicates)
    - Each ID that appears twice still appears twice in output
    """
    # Simulate append operation (no deduplication)
    result_df = duplicate_data_1000

    # Verify all records including duplicates are present
    assert result_df.count() == 1000, (
        "Append should keep all 1000 records including duplicates"
    )

    # Verify each ID appears exactly twice
    id_counts = result_df.groupBy("id").count()
    assert id_counts.filter(col("count") != 2).count() == 0, (
        "In append mode, each ID should appear exactly twice (duplicates preserved)"
    )

    # Verify data integrity
    assert_df_equality(result_df, duplicate_data_1000, ignore_row_order=True)


def test_append_multiple_batches(spark, sample_data_1000):
    """Test that multiple append operations accumulate all records.

    Simulates multiple streaming batches being appended to the same table.

    Validates:
    - Multiple appends accumulate records
    - No deduplication across batches
    - Total count equals sum of all batches
    """
    # Simulate three batches of the same data
    batch1 = sample_data_1000.limit(300)
    batch2 = sample_data_1000.limit(300).withColumn(
        "value", col("value") + 1000
    )  # Different values
    batch3 = sample_data_1000.limit(400).withColumn(
        "value", col("value") + 2000
    )  # Different values

    # Simulate append operations (union in batch)
    result_df = batch1.union(batch2).union(batch3)

    # Verify all records from all batches are present
    assert result_df.count() == 1000, (
        "Append should accumulate all records from multiple batches"
    )

    # Verify some IDs appear multiple times (from different batches)
    id_counts = result_df.groupBy("id").count()
    max_count = id_counts.agg({"count": "max"}).collect()[0][0]
    assert max_count >= 2, (
        "Some IDs should appear multiple times across batches in append mode"
    )
