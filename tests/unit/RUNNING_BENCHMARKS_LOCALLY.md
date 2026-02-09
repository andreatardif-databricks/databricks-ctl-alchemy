# Running Benchmark Tests Locally

## Problem

You may see an ImportError when running pytest locally:

```
ImportError while loading conftest '/path/to/tests/conftest.py'.
tests/conftest.py:5: in <module>
```

## Solution

The benchmark tests (`decryption_performance_benchmark_test.py`) define their own **local Spark session** and don't require Databricks Connect. They can run with just PySpark installed.

### Option 1: Use uv (Recommended)

```bash
# Install all dependencies including databricks-connect
uv sync

# Run benchmarks
uv run pytest tests/unit/decryption_performance_benchmark_test.py -v -s -m "not slow"
```

### Option 2: Install Just PySpark

If you only want to run benchmark tests without Databricks Connect:

```bash
# Install minimal dependencies
pip install pyspark pytest

# Run benchmarks (conftest.py will skip the Databricks fixture)
pytest tests/unit/decryption_performance_benchmark_test.py -v -s -m "not slow"
```

## How It Works

The benchmark tests define their own `spark` fixture that creates a **local Spark session**:

```python
@pytest.fixture(scope="module")
def spark():
    """Create a Spark session for benchmarking."""
    return (
        SparkSession.builder.master("local[4]")
        .appName("decryption_benchmark")
        .getOrCreate()
    )
```

This overrides the `spark` fixture from `tests/conftest.py`, so the Databricks Connect dependency is never used.

## Troubleshooting

### Still Getting Import Errors?

Make sure you have PySpark installed:

```bash
pip install pyspark
# or
uv add pyspark
```

### Type Errors or Other Issues?

Install the full development dependencies:

```bash
uv sync
```

This installs everything including databricks-connect, pycryptodome, and all other dependencies.

## Other Tests

Note that **other tests** in the repository may require Databricks Connect and won't run without it. The `tests/conftest.py` will skip those tests if Databricks Connect isn't available.

To run those tests, you need:
1. Databricks Connect installed (`uv sync`)
2. Databricks authentication configured (see `tests/conftest.py` docstring)
