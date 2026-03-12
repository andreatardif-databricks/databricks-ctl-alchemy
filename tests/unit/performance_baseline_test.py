"""
Performance Baseline Tests

These tests establish performance baselines for critical operations.
They are marked with @pytest.mark.slow so they can be skipped during
regular development (run with: pytest -m "not slow")

Purpose:
- Document expected performance characteristics
- Detect performance regressions
- Validate scalability with production-like data volumes
"""

# ruff: noqa: S101, E402
import os
import sys
import time
from datetime import datetime, timedelta

import pytest
from pyspark.sql import SparkSession, Window
from pyspark.sql.functions import desc, row_number
from pyspark.sql.types import StringType, StructField, StructType, TimestampType

# Add pipeline_framework to path for imports
pipeline_framework_path = os.path.join(
    os.path.dirname(__file__), "..", "..", "src", "pipeline_framework"
)
sys.path.insert(0, pipeline_framework_path)

utils_path = os.path.join(os.path.dirname(__file__), "..", "..", "src")
sys.path.insert(0, utils_path)

from config.pipeline_config import PipelineConfig
from transformer.transformers.load_timestamp_transformer import LoadTimestampTransformer
from transformer.transformers.type_cast_transfromer import TypeCastTransformer


@pytest.mark.slow
def test_deduplication_performance_baseline(spark: SparkSession):
    """
    Establish baseline for deduplication performance.

    Baseline: 100K duplicate records should deduplicate in < 10 seconds
    This simulates CDC merge operations on moderate data volumes.
    """
    # Generate 100K records with 50% duplicates (50K unique IDs, each appearing twice)
    base_time = datetime(2024, 1, 1, 0, 0, 0)
    num_unique = 50_000

    data = []
    for i in range(num_unique):
        # Older version
        data.append(
            (
                i,
                f"user_{i % 10000}",
                f"session_{i}",
                base_time + timedelta(seconds=i),
                f"old_message_{i}",
            )
        )
        # Newer version (should win)
        data.append(
            (
                i,
                f"user_{i % 10000}",
                f"session_{i}",
                base_time + timedelta(seconds=i + 100000),
                f"new_message_{i}",
            )
        )

    schema = StructType(
        [
            StructField("id", StringType()),
            StructField("user_id", StringType()),
            StructField("session_id", StringType()),
            StructField("enqueue_time", TimestampType()),
            StructField("message", StringType()),
        ]
    )

    df = spark.createDataFrame(data, schema)

    # Measure deduplication performance
    start_time = time.time()

    window_spec = Window.partitionBy("id").orderBy(desc("enqueue_time"))
    deduped = (
        df.withColumn("rn", row_number().over(window_spec)).filter("rn = 1").drop("rn")
    )

    # Force execution
    result_count = deduped.count()
    duration = time.time() - start_time

    # ASSERTIONS
    assert result_count == num_unique, f"Expected {num_unique} unique records"

    # Performance baseline: < 10 seconds for 100K records
    assert duration < 10.0, (
        f"Deduplication took {duration:.2f}s, exceeds 10s baseline for 100K records"
    )

    # Document the actual performance
    print(
        f"\n📊 Deduplication Performance: {duration:.2f}s for {len(data)} records "
        f"({len(data) / duration:.0f} records/sec)"
    )


@pytest.mark.slow
def test_type_cast_transformer_performance_baseline(spark: SparkSession):
    """
    Establish baseline for TypeCastTransformer performance.

    Baseline: 100K records with multiple type casts should complete in < 5 seconds
    """
    # Generate 100K records
    num_records = 100_000
    data = [(str(i), str(i * 10), f"name_{i}") for i in range(num_records)]

    schema = StructType(
        [
            StructField("id", StringType()),
            StructField("value", StringType()),
            StructField("name", StringType()),
        ]
    )

    df = spark.createDataFrame(data, schema)

    # Configure transformer
    config = PipelineConfig(
        table="test",
        catalog="cat",
        schema="sch",
        type_cast={"id": "long", "value": "int"},
    )

    transformer = TypeCastTransformer(config)

    # Measure performance
    start_time = time.time()
    result = transformer.transform()(df)
    result_count = result.count()  # Force execution
    duration = time.time() - start_time

    # ASSERTIONS
    assert result_count == num_records

    # Performance baseline: < 5 seconds for 100K records
    assert duration < 5.0, (
        f"Type casting took {duration:.2f}s, exceeds 5s baseline for {num_records} records"
    )

    print(
        f"\n📊 Type Cast Performance: {duration:.2f}s for {num_records} records "
        f"({num_records / duration:.0f} records/sec)"
    )


@pytest.mark.slow
def test_transformer_pipeline_performance_baseline(spark: SparkSession):
    """
    Establish baseline for chained transformer performance.

    Baseline: 100K records through type_cast + load_timestamp should complete in < 8 seconds
    """
    num_records = 100_000
    data = [(str(i), f"value_{i}") for i in range(num_records)]

    schema = StructType(
        [
            StructField("id", StringType()),
            StructField("data", StringType()),
        ]
    )

    df = spark.createDataFrame(data, schema)

    config = PipelineConfig(
        table="test", catalog="cat", schema="sch", type_cast={"id": "long"}
    )

    type_cast = TypeCastTransformer(config)
    load_ts = LoadTimestampTransformer(config)

    # Measure pipeline performance
    start_time = time.time()

    result = df
    result = type_cast.transform()(result)
    result = load_ts.transform()(result)

    result_count = result.count()  # Force execution
    duration = time.time() - start_time

    # ASSERTIONS
    assert result_count == num_records

    # Performance baseline: < 8 seconds for 100K records through 2 transformers
    assert duration < 8.0, (
        f"Transformer pipeline took {duration:.2f}s, exceeds 8s baseline"
    )

    print(
        f"\n📊 Transformer Pipeline Performance: {duration:.2f}s for {num_records} records "
        f"({num_records / duration:.0f} records/sec)"
    )


# @pytest.mark.slow
# def test_large_dataframe_memory_efficiency(spark: SparkSession):
#     """
#     Verify transformers handle large DataFrames without excessive memory usage.

#     This test ensures transformers use Spark's lazy evaluation properly
#     and don't accidentally collect entire DataFrames to driver.
#     """
#     # Create 500K records (larger dataset to test memory)
#     num_records = 500_000
#     data = [(str(i), f"value_{i}", f"extra_{i}") for i in range(num_records)]

#     schema = StructType(
#         [
#             StructField("id", StringType()),
#             StructField("value", StringType()),
#             StructField("extra", StringType()),
#         ]
#     )

#     df = spark.createDataFrame(data, schema)

#     config = PipelineConfig(
#         table="test", catalog="cat", schema="sch", type_cast={"id": "long"}
#     )

#     transformer = TypeCastTransformer(config)

#     # Apply transformation
#     start_time = time.time()
#     result = transformer.transform()(df)

#     # Take small sample to verify it works (don't count entire DF)
#     sample = result.limit(100).collect()
#     duration = time.time() - start_time

#     # ASSERTIONS
#     assert len(sample) == 100, "Should be able to sample results"

#     # Should complete quickly since we're not forcing full evaluation
#     assert duration < 2.0, (
#         f"Transformation setup took {duration:.2f}s, may be eagerly evaluating"
#     )

#     print(
#         f"\n📊 Memory Efficiency Test: {duration:.2f}s to transform and sample "
#         f"{num_records} records (lazy evaluation working)"
#     )


# Performance documentation for future reference
PERFORMANCE_BASELINES = """
Performance Baselines (as of Feb 2026)
======================================

Operation                    | Records | Baseline | Notes
----------------------------|---------|----------|---------------------------
Deduplication (window)      | 100K    | < 10s    | 50K unique IDs, 2x duplicates
Type Cast (2 columns)       | 100K    | < 5s     | String -> Long, Int
Transformer Pipeline (2x)   | 100K    | < 8s     | Type cast + Load timestamp
Large DataFrame Memory      | 500K    | < 2s     | Lazy evaluation verification

Test Environment:
- Spark local mode
- Single executor
- Standard GitHub Actions runner

Production Performance:
- Databricks clusters with multiple executors should be 10-100x faster
- Actual performance depends on cluster size and data distribution
- These baselines detect regressions, not production SLAs

Running Performance Tests:
- Skip during development: pytest -m "not slow"
- Run only performance tests: pytest -m "slow"
- All tests: pytest tests/unit
"""


def test_performance_documentation():
    """Print performance baselines documentation."""
    print(PERFORMANCE_BASELINES)
    assert True  # This is just documentation
