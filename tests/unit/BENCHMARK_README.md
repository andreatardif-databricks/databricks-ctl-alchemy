# Performance Benchmark Tests

## Overview

The `decryption_performance_benchmark_test.py` file contains comprehensive performance benchmarks comparing Python UDF decryption vs Native Spark decryption.

## Quick Start

```bash
# Run fast benchmarks (recommended for quick validation)
pytest tests/unit/decryption_performance_benchmark_test.py -v -s -m "not slow"

# Run all benchmarks (takes 2-3 minutes)
pytest tests/unit/decryption_performance_benchmark_test.py -v -s
```

## What Gets Tested

1. **Small Dataset** (1K rows) - Quick validation
2. **Medium Dataset** (10K rows) - Typical batch size
3. **Large Dataset** (100K rows) - Production scale [SLOW]
4. **Multiple Columns** (10K × 3 cols) - Real-world scenario [SLOW]

## Expected Results

- **Small (1K)**: 1-3x speedup
- **Medium (10K)**: 2-10x speedup
- **Large (100K)**: 5-20x speedup
- **Multiple cols**: 2-10x speedup

## Output Example

```
======================================================================
PERFORMANCE COMPARISON SUMMARY
======================================================================
Dataset size:              10,000 rows

Python UDF time:           8.2456 seconds
Native Spark time:         1.1234 seconds

Python UDF throughput:     1,213 rows/sec
Native Spark throughput:   8,902 rows/sec

⚡ SPEEDUP: 7.34x faster

Time saved:                7.1222 seconds
Efficiency gain:           86.4%
======================================================================
```

## Full Documentation

See: `docs/PERFORMANCE_BENCHMARK_GUIDE.md` for comprehensive guide.

## CI/CD Integration

```yaml
# Run in CI to validate performance doesn't regress
- name: Performance Benchmarks
  run: pytest tests/unit/decryption_performance_benchmark_test.py -m "not slow"
```

## Troubleshooting

**Tests fail with import errors**: Install dependencies with `uv sync` or `pip install pyspark pytest`

**Low speedup**: Ensure Spark 3.5+ and using multiple cores: `.master("local[4]")`

**Tests too slow**: Use `-m "not slow"` to skip large dataset tests
