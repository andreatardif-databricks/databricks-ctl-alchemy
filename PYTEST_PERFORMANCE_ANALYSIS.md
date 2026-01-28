# Pytest Performance Analysis Report

**Date:** 2026-01-28  
**Issue:** Pytest execution taking 3+ minutes in pre-commit hooks  
**Impact:** Poor developer experience during commits  

---

## Executive Summary

The pytest performance issue is primarily caused by **Databricks Spark session initialization overhead**. Each test suite execution creates a remote connection to Databricks serverless compute, which adds significant latency. This is an architectural trade-off for testing with production-like infrastructure.

**Key Findings:**
- ⏱️ Individual test execution: <1 second per test
- 🚀 Session initialization: ~2-3 minutes (estimated primary bottleneck)
- 🧪 Total tests: ~120 tests across 16 files
- 🔌 Architecture: Remote Databricks Connect sessions

---

## Detailed Analysis

### 1. Test Architecture

The test suite uses Databricks Connect to run tests against remote Spark infrastructure:

**File:** `tests/conftest.py`
```python
@pytest.fixture(scope="session")
def spark() -> SparkSession:
    """Creates a remote Spark session using Databricks Connect."""
```

**Key Characteristics:**
- **Session scope:** One Spark session for entire test run (good!)
- **Remote execution:** Connects to Databricks serverless compute
- **Custom dependencies:** Loads phonenumbers library and project wheel
- **Authentication:** Requires Databricks profile or token

### 2. Pre-commit Configuration

**File:** `.pre-commit-config.yaml`
```yaml
- id: pytest
  stages: [pre-push]
  entry: bash -c 'DATABRICKS_CONFIG_PROFILE=ctl-dev DATABRICKS_SERVERLESS_COMPUTE_ID=auto uv run pytest -n auto'
```

**Current Settings:**
- ✅ Runs on `pre-push` (not every commit - good!)
- ✅ Uses `-n auto` for parallel execution
- ✅ Always runs: `always_run: true`

### 3. Performance Bottleneck Analysis

#### Session Initialization Overhead
The primary bottleneck is the Spark session creation, which involves:

1. **Authentication** to Databricks workspace
2. **Serverless compute provisioning** (if not already warm)
3. **Environment setup** with custom libraries:
   - Installing `phonenumbers` library
   - Loading project wheel from Databricks volume
4. **Session establishment** and validation

**Estimated breakdown:**
- Session init: **120-150 seconds** (2-2.5 minutes)
- Test execution: **10-20 seconds** (actual testing)
- Total: **130-170 seconds** (2-3 minutes)

#### Test Execution Performance
Individual test performance is **excellent**:
- Most tests: <0.01 seconds
- REST API tests (with mocking): 0.8-0.9 seconds each
- No individual test performance issues detected

### 4. Tests Requiring Spark Session

**9 out of 16 test files** use the Spark fixture:
1. `append_loader_test.py` - 3 tests
2. `batch_privateai_scrubber_transformer_test.py` - 3 tests
3. `eval_safety_comparison_test.py` - 2 tests
4. `field_redaction_transformer_test.py` - 8 tests
5. `merge_loader_test.py` - 3 tests
6. `trim_phone_transformer_test.py` - 7 tests
7. `vrd_transformer_test.py` - 6 tests
8. `json_cloudfiles_reader_test.py` - 3 tests
9. `kafka_topic_reader_test.py` - 3 tests

**~38 tests** require Spark session out of ~120 total tests.

---

## Root Cause

**The 3-minute delay is justified architectural overhead, not a performance bug.**

The tests are designed to run against **real Databricks infrastructure** rather than local mocks. This provides:
- ✅ High confidence in production behavior
- ✅ Real Spark SQL execution validation
- ✅ Actual UDF testing with custom libraries
- ✅ Integration-level testing

**Trade-off:** High confidence comes at the cost of initialization time.

---

## Recommendations

### Option 1: Smart Test Selection (Quick Win) 🎯
**Run only relevant tests in pre-commit, full suite in CI**

**Impact:** Could reduce execution time by 60-70% for typical commits

**Implementation:**
```yaml
# In .pre-commit-config.yaml
- id: pytest-quick
  stages: [pre-push]
  name: pytest (changed files only)
  entry: bash -c 'git diff --name-only origin/main...HEAD | grep "\.py$" | xargs -r pytest --co -q | head -20 | xargs pytest'
  language: system
  types: [python]
  pass_filenames: false
```

**Pros:**
- Maintains test quality
- Faster feedback for developers
- Still catches relevant issues

**Cons:**
- Slightly more complex setup
- May miss cross-file dependencies

---

### Option 2: Skip Pre-Push Hook for Rapid Iteration 🚀
**Allow developers to bypass for WIP commits**

**Implementation:**
```bash
# Developer can commit with:
git push --no-verify

# Or configure skip for specific scenarios:
SKIP=pytest git push
```

**Add to README:**
```markdown
## Development Workflow

For rapid iteration, you can skip the pre-push pytest hook:
```bash
SKIP=pytest git push
```

**Note:** CI will still run all tests. Only use for WIP commits.
```

**Pros:**
- Immediate relief for developers
- No code changes needed
- Still enforced in CI

**Cons:**
- Relies on developer discipline
- May increase CI failures

---

### Option 3: Local Spark Testing (Major Refactor) ⚠️
**Replace Databricks Connect with local Spark**

**NOT RECOMMENDED** because:
- ❌ Loses production parity
- ❌ Can't test Databricks-specific features
- ❌ Loses UDF validation with custom libraries
- ❌ Significant test refactoring required
- ❌ May hide real issues

---

### Option 4: Session Caching/Reuse (Advanced) 🔧
**Cache initialized Spark session across test runs**

**Potential implementation:**
- Store session in persistent file
- Implement session health check
- Reuse if healthy, recreate if stale

**Challenges:**
- Complex implementation
- Session state management
- May cause flaky tests
- Limited benefit (session is already scoped to full run)

---

### Option 5: Split Unit vs Integration Tests (Recommended Long-term) ⭐
**Separate fast unit tests from slow integration tests**

**Structure:**
```
tests/
  ├── unit/          # Fast, no Spark (<5 seconds total)
  │   ├── utils/
  │   └── validators/
  └── integration/   # Spark-based (current 3 minutes)
      ├── transformers/
      └── loaders/
```

**Pre-commit runs:** Only unit tests  
**CI runs:** Both unit and integration tests

**Benefits:**
- ✅ Sub-second pre-commit feedback
- ✅ Full integration testing in CI
- ✅ Better test organization
- ✅ Encourages writing more unit tests

**Effort:** Medium (requires test refactoring)

---

## Immediate Action Items

### Recommendation: Hybrid Approach

**Phase 1 (Immediate - Low effort):**
1. ✅ Document the performance characteristics (this report)
2. ✅ Update README with `SKIP=pytest` option for rapid iteration
3. ✅ Set developer expectations

**Phase 2 (Short-term - Medium effort):**
1. Evaluate splitting tests into unit/integration categories
2. Configure pre-commit to run only unit tests
3. Keep full suite in CI

**Phase 3 (Long-term - If needed):**
1. Monitor if Phase 2 provides sufficient improvement
2. Consider session pooling if issues persist
3. Evaluate alternative testing strategies

---

## Conclusion

**The 3-minute pytest delay is primarily due to Databricks Spark session initialization, which is an architectural choice providing high-confidence testing against production-like infrastructure.**

**This is NOT a test performance bug** - individual tests run efficiently. The delay is a trade-off between test confidence and developer experience.

**Recommended path forward:**
1. Accept the trade-off for now with better documentation
2. Provide developers with skip options for WIP commits
3. Consider test splitting if the issue becomes a major blocker

The current architecture provides **high value** through production-parity testing. Any optimization should carefully consider this benefit.

---

## Technical Details

### Session Initialization Code
Location: `tests/conftest.py:27-73`

Key operations:
```python
env = (
    DatabricksEnv()
    .withDependencies(custom_libraries)      # Downloads libraries
    .withDependencies(project_packages)      # Loads project wheel
)
builder.withEnvironment(env).getOrCreate()   # Provisions compute
```

### Parallel Execution
- Currently uses `-n auto` (pytest-xdist)
- Effective for test execution parallelization
- Does NOT parallelize session initialization (single session for all workers)

### Test Count Summary
- Total: ~120 tests
- Spark-dependent: ~38 tests (32%)
- Non-Spark: ~82 tests (68%)

This distribution suggests that splitting tests could yield significant benefits.
