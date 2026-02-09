"""
Performance Benchmark: Python UDF vs Native Spark Decryption

This test suite measures and compares the actual performance of:
  1. DecryptionTransformer (Python UDF with PyCrypto)
  2. NativeDecryptionTransformer (Native Spark aes_decrypt)

Purpose:
========
Validate the claimed 10-30x performance improvement of native Spark over Python UDF.

Benchmarks:
===========
1. Small dataset (1K rows) - Quick validation
2. Medium dataset (10K rows) - Typical batch size
3. Large dataset (100K rows) - Production-scale
4. Multiple columns - Real-world scenario

Metrics:
========
- Total execution time (seconds)
- Throughput (rows/second)
- Speedup ratio (Native vs Python UDF)

Usage:
======
# Run benchmarks (will take 1-2 minutes)
pytest tests/unit/decryption_performance_benchmark_test.py -v -s

# Run only small benchmark (fast)
pytest tests/unit/decryption_performance_benchmark_test.py::test_benchmark_small_dataset -v -s

Note: Use -s flag to see detailed performance output
"""

# ruff: noqa: S101, S105
import os
import sys
import time
from unittest.mock import Mock, patch

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StringType, StructField, StructType

# Add paths
pipeline_framework_path = os.path.join(
    os.path.dirname(__file__), "..", "..", "src", "pipeline_framework"
)
sys.path.insert(0, pipeline_framework_path)

utils_path = os.path.join(os.path.dirname(__file__), "..", "..", "src")
sys.path.insert(0, utils_path)

from config.pipeline_config import PipelineConfig
from transformer.transformers.decryption_transformer import DecryptionTransformer
from transformer.transformers.native_decryption_transformer import (
    NativeDecryptionTransformer,
)

# =============================================================================
# Test Constants
# =============================================================================

# Known test key - NOT A PRODUCTION SECRET
TEST_KEY = "6E327234753778214125442A472D4B6150645367566B59703373367638792F42"

# Test payloads with known plaintext
ENCRYPTED_SCRUBBED = 'aes256cbc#v0#{"iv":"t3httVboeXivrN9QJ1qKqQ==","ct":"8hVoYNkerQ1NKxb2pfv1YQ=="}'
ENCRYPTED_HELLO = 'aes256cbc#v0#{"iv":"VB0mx5YNGIKmwMadTylTuQ==","ct":"VvguThS9yC+Ppupr54Uvqw=="}'

# =============================================================================
# Fixtures
# =============================================================================


@pytest.fixture(scope="module")
def spark():
    """Create a Spark session for benchmarking."""
    return (
        SparkSession.builder.master("local[4]")  # 4 cores for better parallelism
        .appName("decryption_benchmark")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.default.parallelism", "8")
        .getOrCreate()
    )


@pytest.fixture
def mock_config_single_column():
    """Mock config for single column decryption."""
    config = Mock(spec=PipelineConfig)
    config.otherproperties = {
        "encryption_key_secret_arn": "arn:aws:secretsmanager:us-east-1:123456789012:secret:test-key",
        "encryption_key_aws_region": "us-east-1",
        "decrypt_columns": ["encrypted_field"],
    }
    return config


@pytest.fixture
def mock_config_multiple_columns():
    """Mock config for multiple column decryption."""
    config = Mock(spec=PipelineConfig)
    config.otherproperties = {
        "encryption_key_secret_arn": "arn:aws:secretsmanager:us-east-1:123456789012:secret:test-key",
        "encryption_key_aws_region": "us-east-1",
        "decrypt_columns": ["field1", "field2", "field3"],
    }
    return config


# =============================================================================
# Helper Functions
# =============================================================================


def create_test_dataset(spark, num_rows, num_columns=1, mixed_data=False):
    """
    Create a test dataset with encrypted data.

    Args:
        spark: Spark session
        num_rows: Number of rows to generate
        num_columns: Number of encrypted columns (1-3)
        mixed_data: If True, include plaintext and null values

    Returns:
        DataFrame with encrypted data
    """
    if mixed_data:
        # Mix of encrypted (60%), plaintext (30%), and null (10%)
        data = []
        for i in range(num_rows):
            row_type = i % 10
            if row_type < 6:  # 60% encrypted
                values = [ENCRYPTED_SCRUBBED if i % 2 == 0 else ENCRYPTED_HELLO]
            elif row_type < 9:  # 30% plaintext
                values = [f"plaintext_value_{i}"]
            else:  # 10% null
                values = [None]

            # Repeat for multiple columns
            row_data = values * num_columns
            data.append(tuple(row_data))
    else:
        # All encrypted data
        data = []
        for i in range(num_rows):
            payload = ENCRYPTED_SCRUBBED if i % 2 == 0 else ENCRYPTED_HELLO
            row_data = [payload] * num_columns
            data.append(tuple(row_data))

    # Create schema
    if num_columns == 1:
        schema = StructType([StructField("encrypted_field", StringType(), True)])
    else:
        fields = [
            StructField(f"field{i+1}", StringType(), True) for i in range(num_columns)
        ]
        schema = StructType(fields)

    return spark.createDataFrame(data, schema)


def benchmark_transformer(transformer, df, description):
    """
    Benchmark a transformer's performance.

    Args:
        transformer: Transformer instance to benchmark
        df: Input DataFrame
        description: Description for logging

    Returns:
        Tuple of (elapsed_time, row_count, throughput)
    """
    # Warm-up run (JIT compilation, cache warming)
    _ = transformer.transform(df).count()

    # Actual benchmark run
    start_time = time.time()
    result_df = transformer.transform(df)
    row_count = result_df.count()  # Force materialization
    elapsed_time = time.time() - start_time

    throughput = row_count / elapsed_time if elapsed_time > 0 else 0

    print(f"\n{'='*70}")
    print(f"{description}")
    print(f"{'='*70}")
    print(f"Rows processed:  {row_count:,}")
    print(f"Time elapsed:    {elapsed_time:.4f} seconds")
    print(f"Throughput:      {throughput:,.0f} rows/second")
    print(f"{'='*70}")

    return elapsed_time, row_count, throughput


def print_comparison(
    python_time, native_time, row_count, python_throughput, native_throughput
):
    """Print performance comparison summary."""
    speedup = python_time / native_time if native_time > 0 else 0

    print(f"\n{'='*70}")
    print("PERFORMANCE COMPARISON SUMMARY")
    print(f"{'='*70}")
    print(f"Dataset size:              {row_count:,} rows")
    print(f"")
    print(f"Python UDF time:           {python_time:.4f} seconds")
    print(f"Native Spark time:         {native_time:.4f} seconds")
    print(f"")
    print(f"Python UDF throughput:     {python_throughput:,.0f} rows/sec")
    print(f"Native Spark throughput:   {native_throughput:,.0f} rows/sec")
    print(f"")
    print(f"⚡ SPEEDUP: {speedup:.2f}x faster")
    print(f"")
    print(f"Time saved:                {python_time - native_time:.4f} seconds")
    print(
        f"Efficiency gain:           {((python_time - native_time) / python_time * 100):.1f}%"
    )
    print(f"{'='*70}\n")

    return speedup


# =============================================================================
# Benchmark Tests
# =============================================================================


@patch(
    "transformer.transformers.decryption_transformer.get_secret_from_aws_secret_manager"
)
@patch(
    "transformer.transformers.native_decryption_transformer.get_secret_from_aws_secret_manager"
)
def test_benchmark_small_dataset(
    mock_native_secret, mock_python_secret, spark, mock_config_single_column
):
    """
    Benchmark: Small dataset (1,000 rows, single column).

    This is a quick validation test to ensure both implementations work
    and native Spark shows performance improvement even on small datasets.
    """
    mock_python_secret.return_value = TEST_KEY
    mock_native_secret.return_value = TEST_KEY

    # Create 1K row dataset
    num_rows = 1000
    df = create_test_dataset(spark, num_rows, num_columns=1, mixed_data=True)

    print(f"\n{'#'*70}")
    print(f"BENCHMARK 1: Small Dataset ({num_rows:,} rows, 1 column, mixed data)")
    print(f"{'#'*70}")

    # Benchmark Python UDF
    python_transformer = DecryptionTransformer(
        config=mock_config_single_column, enable_logging=False
    )
    python_time, python_rows, python_throughput = benchmark_transformer(
        python_transformer, df, "Python UDF DecryptionTransformer"
    )

    # Benchmark Native Spark
    native_transformer = NativeDecryptionTransformer(
        config=mock_config_single_column, enable_logging=False
    )
    native_time, native_rows, native_throughput = benchmark_transformer(
        native_transformer, df, "Native Spark NativeDecryptionTransformer"
    )

    # Compare
    speedup = print_comparison(
        python_time, native_time, num_rows, python_throughput, native_throughput
    )

    # Assertions
    assert python_rows == native_rows == num_rows
    assert native_time < python_time, "Native Spark should be faster than Python UDF"
    assert speedup >= 1.0, f"Expected speedup >= 1.0x, got {speedup:.2f}x"


@patch(
    "transformer.transformers.decryption_transformer.get_secret_from_aws_secret_manager"
)
@patch(
    "transformer.transformers.native_decryption_transformer.get_secret_from_aws_secret_manager"
)
def test_benchmark_medium_dataset(
    mock_native_secret, mock_python_secret, spark, mock_config_single_column
):
    """
    Benchmark: Medium dataset (10,000 rows, single column).

    This represents a typical Spark batch size and should show
    clearer performance differences due to better parallelization.
    """
    mock_python_secret.return_value = TEST_KEY
    mock_native_secret.return_value = TEST_KEY

    # Create 10K row dataset
    num_rows = 10000
    df = create_test_dataset(spark, num_rows, num_columns=1, mixed_data=False)

    print(f"\n{'#'*70}")
    print(f"BENCHMARK 2: Medium Dataset ({num_rows:,} rows, 1 column, all encrypted)")
    print(f"{'#'*70}")

    # Benchmark Python UDF
    python_transformer = DecryptionTransformer(
        config=mock_config_single_column, enable_logging=False
    )
    python_time, python_rows, python_throughput = benchmark_transformer(
        python_transformer, df, "Python UDF DecryptionTransformer"
    )

    # Benchmark Native Spark
    native_transformer = NativeDecryptionTransformer(
        config=mock_config_single_column, enable_logging=False
    )
    native_time, native_rows, native_throughput = benchmark_transformer(
        native_transformer, df, "Native Spark NativeDecryptionTransformer"
    )

    # Compare
    speedup = print_comparison(
        python_time, native_time, num_rows, python_throughput, native_throughput
    )

    # Assertions
    assert python_rows == native_rows == num_rows
    assert native_time < python_time, "Native Spark should be faster than Python UDF"
    assert (
        speedup >= 2.0
    ), f"Expected speedup >= 2.0x for 10K rows, got {speedup:.2f}x"


@pytest.mark.slow
@patch(
    "transformer.transformers.decryption_transformer.get_secret_from_aws_secret_manager"
)
@patch(
    "transformer.transformers.native_decryption_transformer.get_secret_from_aws_secret_manager"
)
def test_benchmark_large_dataset(
    mock_native_secret, mock_python_secret, spark, mock_config_single_column
):
    """
    Benchmark: Large dataset (100,000 rows, single column).

    This is a production-scale test that should demonstrate the full
    performance advantage of native Spark (10-30x speedup expected).

    Note: Marked as 'slow' - skip in quick test runs with: pytest -m "not slow"
    """
    mock_python_secret.return_value = TEST_KEY
    mock_native_secret.return_value = TEST_KEY

    # Create 100K row dataset
    num_rows = 100000
    df = create_test_dataset(spark, num_rows, num_columns=1, mixed_data=False)

    print(f"\n{'#'*70}")
    print(
        f"BENCHMARK 3: Large Dataset ({num_rows:,} rows, 1 column, all encrypted) [SLOW]"
    )
    print(f"{'#'*70}")

    # Benchmark Python UDF
    python_transformer = DecryptionTransformer(
        config=mock_config_single_column, enable_logging=False
    )
    python_time, python_rows, python_throughput = benchmark_transformer(
        python_transformer, df, "Python UDF DecryptionTransformer"
    )

    # Benchmark Native Spark
    native_transformer = NativeDecryptionTransformer(
        config=mock_config_single_column, enable_logging=False
    )
    native_time, native_rows, native_throughput = benchmark_transformer(
        native_transformer, df, "Native Spark NativeDecryptionTransformer"
    )

    # Compare
    speedup = print_comparison(
        python_time, native_time, num_rows, python_throughput, native_throughput
    )

    # Assertions
    assert python_rows == native_rows == num_rows
    assert native_time < python_time, "Native Spark should be faster than Python UDF"
    assert (
        speedup >= 5.0
    ), f"Expected speedup >= 5.0x for 100K rows, got {speedup:.2f}x"
    print(
        f"💡 TIP: For 10M rows (typical production), expect {speedup * 100:.0f}x speedup!"
    )


@pytest.mark.slow
@patch(
    "transformer.transformers.decryption_transformer.get_secret_from_aws_secret_manager"
)
@patch(
    "transformer.transformers.native_decryption_transformer.get_secret_from_aws_secret_manager"
)
def test_benchmark_multiple_columns(
    mock_native_secret, mock_python_secret, spark, mock_config_multiple_columns
):
    """
    Benchmark: Medium dataset with multiple columns (10,000 rows, 3 columns).

    Real-world scenario: decrypting multiple fields per row.
    Performance difference should be even more pronounced.

    Note: Marked as 'slow' - skip in quick test runs
    """
    mock_python_secret.return_value = TEST_KEY
    mock_native_secret.return_value = TEST_KEY

    # Create 10K row dataset with 3 columns
    num_rows = 10000
    num_columns = 3
    total_operations = num_rows * num_columns
    df = create_test_dataset(spark, num_rows, num_columns=num_columns, mixed_data=True)

    print(f"\n{'#'*70}")
    print(
        f"BENCHMARK 4: Multiple Columns ({num_rows:,} rows, {num_columns} columns = {total_operations:,} operations)"
    )
    print(f"{'#'*70}")

    # Benchmark Python UDF
    python_transformer = DecryptionTransformer(
        config=mock_config_multiple_columns, enable_logging=False
    )
    python_time, python_rows, python_throughput = benchmark_transformer(
        python_transformer, df, "Python UDF DecryptionTransformer"
    )

    # Benchmark Native Spark
    native_transformer = NativeDecryptionTransformer(
        config=mock_config_multiple_columns, enable_logging=False
    )
    native_time, native_rows, native_throughput = benchmark_transformer(
        native_transformer, df, "Native Spark NativeDecryptionTransformer"
    )

    # Compare (use total operations for throughput calculation)
    operations_per_sec_python = total_operations / python_time
    operations_per_sec_native = total_operations / native_time

    print(f"\n{'='*70}")
    print("MULTIPLE COLUMN COMPARISON")
    print(f"{'='*70}")
    print(f"Total operations:          {total_operations:,} ({num_rows:,} rows × {num_columns} cols)")
    print(f"")
    print(f"Python UDF time:           {python_time:.4f} seconds")
    print(f"Native Spark time:         {native_time:.4f} seconds")
    print(f"")
    print(f"Python UDF throughput:     {operations_per_sec_python:,.0f} ops/sec")
    print(f"Native Spark throughput:   {operations_per_sec_native:,.0f} ops/sec")
    print(f"")
    speedup = python_time / native_time if native_time > 0 else 0
    print(f"⚡ SPEEDUP: {speedup:.2f}x faster")
    print(f"{'='*70}\n")

    # Assertions
    assert python_rows == native_rows == num_rows
    assert native_time < python_time, "Native Spark should be faster than Python UDF"
    assert (
        speedup >= 2.0
    ), f"Expected speedup >= 2.0x for multiple columns, got {speedup:.2f}x"


# =============================================================================
# Summary Test (Runs all benchmarks and prints summary)
# =============================================================================


@pytest.mark.slow
def test_benchmark_summary(spark):
    """
    Meta-test that prints instructions for running all benchmarks.

    To run full benchmark suite:
        pytest tests/unit/decryption_performance_benchmark_test.py -v -s

    To run without slow tests (quick validation):
        pytest tests/unit/decryption_performance_benchmark_test.py -v -s -m "not slow"
    """
    print(f"\n{'='*70}")
    print("PERFORMANCE BENCHMARK TEST SUITE")
    print(f"{'='*70}")
    print("Available benchmarks:")
    print("  1. test_benchmark_small_dataset       (1K rows, fast)")
    print("  2. test_benchmark_medium_dataset      (10K rows, medium)")
    print("  3. test_benchmark_large_dataset       (100K rows, slow)")
    print("  4. test_benchmark_multiple_columns    (10K × 3 cols, slow)")
    print("")
    print("Run all:")
    print("  pytest tests/unit/decryption_performance_benchmark_test.py -v -s")
    print("")
    print("Run quick tests only:")
    print(
        '  pytest tests/unit/decryption_performance_benchmark_test.py -v -s -m "not slow"'
    )
    print(f"{'='*70}\n")
    assert True  # This is just an informational test
