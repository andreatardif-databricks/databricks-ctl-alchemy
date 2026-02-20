# Integration Test Sample Size Update

**Date:** February 19, 2026  
**Change:** Updated integration tests to use 10,000 record sample size

---

## Summary

Updated `transformer_pipeline_integration_test.py` to use **10,000 records** for all integration tests (except the empty DataFrame test which remains at 0 by design).

## Rationale

- **Realistic Validation:** 10K records better simulates production data volumes
- **Performance Balance:** Large enough to catch real-world issues, small enough for fast CI
- **Data Quality:** Includes realistic null distribution (~10% nulls) in null propagation tests
- **Consistency:** All integration tests now use the same sample size

## Changes Made

### Files Modified
- `tests/unit/transformer_pipeline_integration_test.py`

### Tests Updated

| Test Function | Before | After | Notes |
|--------------|--------|-------|-------|
| `test_transformer_pipeline_preserves_all_columns` | 3 rows | 10,000 rows | Various id, name, value combinations |
| `test_transformer_order_affects_output` | 3 rows | 10,000 rows | Sequential IDs |
| `test_transformer_pipeline_with_null_propagation` | 3 rows | 10,000 rows | ~10% nulls (1,000 null values, 1,000 null IDs) |
| `test_multiple_transformers_with_same_column` | 3 rows | 10,000 rows | 3 status types repeated |
| `test_transformer_pipeline_integration_with_actual_use_case` | 3 rows | 10,000 rows | Realistic conversation data |
| `test_transformer_pipeline_empty_dataframe` | 0 rows | 0 rows | **Unchanged** - tests empty case |

### Data Generation Patterns

**Simple Sequential:**
```python
data = [(str(i), f"name_{i % 100}", str(i * 10)) for i in range(10000)]
```

**Null Distribution (10% nulls):**
```python
for i in range(10000):
    if i % 10 == 0:
        # Null value
        data.append((str(i), None, f"user_{i}"))
    elif i % 10 == 5:
        # Null id
        data.append((None, str(i * 100), f"user_{i}"))
    else:
        # Normal record
        data.append((str(i), str(i * 100), f"user_{i}"))
```

**Realistic Bronze Data:**
```python
bronze_data = [
    (str(10000 + i), str(i % 20 + 1), f"user_{i % 500}", f"2024-{(i % 12) + 1:02d}-{(i % 28) + 1:02d}")
    for i in range(10000)
]
```

## Performance Impact

- **Before:** Tests ran very fast (~1-2 seconds total)
- **After:** Tests still fast but more thorough (~5-10 seconds total)
- **CI Impact:** Minimal - still within acceptable test time budgets

## Not Changed

### Performance Baseline Tests
Performance tests remain at their original sizes:
- `test_deduplication_performance_baseline`: 100K records (50K unique)
- `test_type_cast_transformer_performance_baseline`: 100K records
- `test_transformer_pipeline_performance_baseline`: 100K records
- `test_large_dataframe_memory_efficiency`: 500K records

**Reason:** These are marked `@pytest.mark.slow` and serve a different purpose (performance regression detection). They test at larger scales to validate performance characteristics.

## Verification

```bash
# Run integration tests
pytest tests/unit/transformer_pipeline_integration_test.py -v

# Run without slow tests (default)
pytest tests/unit -m "not slow" -v

# All tests
pytest tests/unit -v
```

## Benefits

1. **Better Coverage:** 10K records reveals issues that small samples miss
2. **Realistic Nulls:** Null propagation test now has meaningful null distribution
3. **Data Variety:** More diverse data patterns (e.g., 100 unique names, 500 unique users)
4. **Production Confidence:** Validates transformers at realistic scale
5. **Edge Cases:** Larger sample size increases chance of finding edge cases

## Migration Notes

If you need to update other integration tests to this standard:

1. Replace hardcoded data lists with generator expressions: `range(10000)`
2. Add docstring noting "Uses 10,000 records to simulate realistic data volumes"
3. Update assertions to match new row counts
4. Consider adding realistic data patterns (modulo operations for variety)

---

*This change aligns with industry best practices for integration testing where tests use meaningful sample sizes that represent production scenarios while remaining fast enough for CI/CD pipelines.*
