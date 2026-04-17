"""
Unit tests for VRD (Victory over Raw Data) Transformer
"""

# ruff: noqa: S101, E402
import os
import sys

import pytest
from chispa.dataframe_comparer import assert_df_equality
from pyspark.sql import SparkSession

# Add pipeline_framework to path for imports
pipeline_framework_path = os.path.join(
    os.path.dirname(__file__), "..", "..", "src", "pipeline_framework"
)
sys.path.insert(0, pipeline_framework_path)

from config.pipeline_config import PipelineConfig
from transformer.transformers.vrd_transformer import VRDTransformer


@pytest.fixture
def sample_config():
    """Create a sample PipelineConfig for testing"""
    return PipelineConfig(
        table="test_table",
        reader="json",
        loader="append",
    )


def test_vrd_transformer_no_filters(spark: SparkSession, sample_config: PipelineConfig):
    """Test VRD transformer with no filters configured - should return unchanged DataFrame"""
    # Create test data
    data = [
        ("user_1", "test@example.com", 25),
        ("user_2", "another@example.com", 30),
        ("user_3", "third@example.com", 35),
    ]
    df = spark.createDataFrame(data, ["user_id", "email", "age"])

    # Configure transformer with no filters
    sample_config.vrd_filter_config = []
    transformer = VRDTransformer(sample_config, enable_logging=False)

    # Apply transformation
    result_df = transformer._transform(df)

    # Verify no rows were filtered
    assert result_df.count() == 3
    assert_df_equality(df, result_df)


def test_vrd_transformer_single_value_filter(
    spark: SparkSession, sample_config: PipelineConfig
):
    """Test VRD transformer filtering a single user ID"""
    # Create test data
    data = [
        ("user_1", "test@example.com", 25),
        ("user_2", "another@example.com", 30),
        ("user_3", "third@example.com", 35),
        ("vrd_delete", "delete@example.com", 40),
    ]
    df = spark.createDataFrame(data, ["user_id", "email", "age"])

    # Configure transformer with VRD filter
    sample_config.vrd_filter_config = [
        {"user_id": "F.col('user_id') == F.lit('vrd_delete')"}
    ]
    transformer = VRDTransformer(sample_config, enable_logging=False)

    # Apply transformation
    result_df = transformer._transform(df)

    # Verify one row was filtered out
    assert result_df.count() == 3
    result_ids = {row.user_id for row in result_df.select("user_id").collect()}
    assert "vrd_delete" not in result_ids


def test_vrd_transformer_multiple_values_filter(
    spark: SparkSession, sample_config: PipelineConfig
):
    """Test VRD transformer filtering multiple values using isin()"""
    # Create test data
    data = [
        ("user_1", "test@example.com", 25),
        ("vrd_001", "vrd1@example.com", 30),
        ("user_3", "third@example.com", 35),
        ("vrd_002", "vrd2@example.com", 40),
        ("user_5", "fifth@example.com", 45),
    ]
    df = spark.createDataFrame(data, ["user_id", "email", "age"])

    # Configure transformer with VRD filter for multiple values
    sample_config.vrd_filter_config = [
        {"user_id": "F.col('user_id').isin(['vrd_001', 'vrd_002'])"}
    ]
    transformer = VRDTransformer(sample_config, enable_logging=False)

    # Apply transformation
    result_df = transformer._transform(df)

    # Verify two rows were filtered out
    assert result_df.count() == 3
    result_ids = {row.user_id for row in result_df.select("user_id").collect()}
    assert "vrd_001" not in result_ids
    assert "vrd_002" not in result_ids


def test_vrd_transformer_multiple_column_filters(
    spark: SparkSession, sample_config: PipelineConfig
):
    """Test VRD transformer with filters on multiple columns"""
    # Create test data
    data = [
        ("user_1", "test@example.com", "555-1234"),
        ("user_2", "another@example.com", "555-5678"),
        ("user_3", "third@example.com", "555-9999"),
        ("vrd_user", "vrd@example.com", "555-0000"),
    ]
    df = spark.createDataFrame(data, ["user_id", "email", "phone"])

    # Configure transformer with filters on multiple columns
    sample_config.vrd_filter_config = [
        {"user_id": "F.col('user_id') == F.lit('vrd_user')"},
        {"phone": "F.col('phone').isin(['555-5678'])"},
    ]
    transformer = VRDTransformer(sample_config, enable_logging=False)

    # Apply transformation
    result_df = transformer._transform(df)

    # Verify two rows were filtered out
    assert result_df.count() == 2
    result_ids = {row.user_id for row in result_df.select("user_id").collect()}
    assert "vrd_user" not in result_ids
    assert "user_2" not in result_ids


def test_vrd_transformer_100_records(
    spark: SparkSession, sample_config: PipelineConfig
):
    """Test VRD transformer with 100 records to validate performance and correctness"""
    # Create 100 test records
    data = []
    vrd_user_ids = set()

    for i in range(100):
        user_id = f"user_{i}"
        email = f"user{i}@example.com"
        age = 20 + (i % 50)

        # Mark every 100th user for VRD deletion
        if i % 100 == 0:
            user_id = f"vrd_user_{i}"
            vrd_user_ids.add(user_id)

        data.append((user_id, email, age))

    df = spark.createDataFrame(data, ["user_id", "email", "age"])

    # Verify initial count
    assert df.count() == 100

    # Configure transformer to filter VRD users (every 100th user)
    sample_config.vrd_filter_config = [
        {"user_id": "F.col('user_id').startswith('vrd_user_')"}
    ]
    transformer = VRDTransformer(sample_config, enable_logging=False)

    # Apply transformation
    result_df = transformer._transform(df)

    # Verify correct number of rows filtered
    # Should filter 1 user (user 0)
    expected_remaining = 100 - 1
    assert result_df.count() == expected_remaining

    # Verify no VRD users remain
    result_ids = {row.user_id for row in result_df.collect()}
    assert len(vrd_user_ids.intersection(result_ids)) == 0

    # Verify all non-VRD users remain
    assert all(f"user_{i}" in result_ids for i in range(100) if i % 100 != 0)


def test_vrd_transformer_100_records_multiple_filters(
    spark: SparkSession, sample_config: PipelineConfig
):
    """Test VRD transformer with 100 records and multiple filter conditions"""
    # Create 100 test records with various patterns
    data = []
    expected_filtered_count = 0

    for i in range(100):
        user_id = f"user_{i}"
        email = f"user{i}@example.com"
        status = "active"

        # Pattern 1: Every 50th user has VRD in email (2 users: 0, 50)
        if i % 50 == 0:
            email = f"vrd_delete_{i}@example.com"
            expected_filtered_count += 1

        # Pattern 2: Every 75th user has deleted status (2 users: 0, 75, minus overlap)
        if i % 75 == 0:
            status = "deleted"
            if i % 50 != 0:  # Don't double-count overlap
                expected_filtered_count += 1

        data.append((user_id, email, status))

    df = spark.createDataFrame(data, ["user_id", "email", "status"])

    # Configure transformer with multiple filters
    sample_config.vrd_filter_config = [
        {"email": "F.col('email').contains('vrd_delete')"},
        {"status": "F.col('status') == F.lit('deleted')"},
    ]
    transformer = VRDTransformer(sample_config, enable_logging=False)

    # Apply transformation
    result_df = transformer._transform(df)

    # Verify correct filtering
    expected_remaining = 100 - expected_filtered_count
    actual_remaining = result_df.count()

    # Should filter ~3 users (2 with vrd_delete + 1 with deleted status, minus overlaps)
    assert actual_remaining == expected_remaining

    # Verify no filtered records remain using DataFrame operations
    assert result_df.filter("email LIKE '%vrd_delete%'").count() == 0
    assert result_df.filter("status = 'deleted'").count() == 0


# =============================================================================
# Section 7 (P0): Security / eval() tests
# VRDTransformer does NOT catch eval() errors — they propagate raw.
# This is a known behavioral gap vs FieldRedactionTransformer.
# These tests lock in the current behaviour so any fix is a deliberate change.
# =============================================================================


def test_vrd_eval_os_raises_name_error_propagates(
    spark: SparkSession, sample_config: PipelineConfig
):
    """
    `os` is not in the VRD eval namespace, so NameError propagates.
    BEHAVIORAL GAP: unlike FieldRedactionTransformer, VRD has no error handling.
    """
    df = spark.createDataFrame([("user_1",)], ["user_id"])
    sample_config.vrd_filter_config = [{"user_id": "os.getcwd()"}]
    transformer = VRDTransformer(sample_config, enable_logging=False)

    with pytest.raises(NameError):
        transformer._transform(df)


def test_vrd_eval_open_raises_name_error_propagates(
    spark: SparkSession, sample_config: PipelineConfig
):
    """
    `open` is not in the VRD eval namespace({F, df} only), so NameError propagates.
    """
    df = spark.createDataFrame([("user_1",)], ["user_id"])
    sample_config.vrd_filter_config = [{"user_id": "open('/etc/passwd').read()"}]
    transformer = VRDTransformer(sample_config, enable_logging=False)

    with pytest.raises(NameError):
        transformer._transform(df)


def test_vrd_eval_valid_expression_works(
    spark: SparkSession, sample_config: PipelineConfig
):
    """
    A well-formed PySpark expression using F.col() must filter correctly
    with no exception raised.
    """
    data = [("del_1",), ("keep_1",), ("del_2",)]
    df = spark.createDataFrame(data, ["user_id"])
    sample_config.vrd_filter_config = [
        {"user_id": "F.col('user_id').isin(['del_1', 'del_2'])"}
    ]
    transformer = VRDTransformer(sample_config, enable_logging=False)
    result = transformer._transform(df)
    remaining = {r.user_id for r in result.collect()}
    assert remaining == {"keep_1"}
