# UAT Testing Framework

This directory contains the end-to-end UAT (User Acceptance Testing) framework for the Chimera Pipeline.

## 📁 Directory Structure

```
uat/
├── README.md                           # This file
├── UAT_TEST_PLAN.md                   # Complete UAT test plan document
├── run_uat_tests_v2.py                # Local execution wrapper script
└── notebooks/
    ├── uat_test_runner_v2.py          # Main Databricks notebook test runner
    └── tests/                          # Organized test modules
        ├── __init__.py
        ├── base_test.py                # Base test classes and utilities
        ├── setup_tests.py              # Environment setup tests
        ├── bronze_tests.py             # Bronze layer data quality tests
        ├── silver_tests.py             # Silver layer transformation tests
        └── e2e_tests.py                # End-to-end integration tests
```

## 🎯 Test Coverage

### Test Categories

#### 1. **Setup Tests** (4 tests)
- Catalog permissions validation
- S3 access verification
- Required tables existence
- Private AI service connectivity

#### 2. **Bronze Layer Tests** (2 tests)
- **S3 to Bronze ID Comparison**: Validates unique IDs from recent S3 batch exist in bronze
- **Merge Behavior**: Ensures no duplicate IDs across all tables (validates merge operation)

#### 3. **Silver Layer Tests** (2 tests)
- **Bronze-Silver Count Comparison**: Validates record counts are consistent (< 5% variance)
- **Data Freshness**: Ensures silver tables are updated regularly (< 48 hours old)

#### 4. **End-to-End Tests** (4 tests)
- Complete data flow (S3 → Bronze → Silver)
- Table coverage validation
- Data freshness checks
- Transformation completeness

**Total: 12 automated tests**

## 🚀 Usage

### Method 1: Run Directly in Databricks Notebook

1. Upload `notebooks/uat_test_runner_v2.py` and `notebooks/tests/` to Databricks workspace

2. Create a new notebook and import:
```python
%run /Workspace/uat/notebooks/uat_test_runner_v2

# Run all tests
runner = UATTestRunner(env="dev")
runner.run_all_tests()
runner.generate_report()
```

3. View report and results

### Method 2: Use Local Wrapper Script

#### Install Dependencies

```bash
# Install Databricks CLI
pip install databricks-cli

# Configure authentication
databricks configure --token
```

#### Basic Usage

```bash
# Run all tests in dev environment
python uat/run_uat_tests_v2.py --env dev

# Run specific test phase in stg environment
python uat/run_uat_tests_v2.py --env stg --phase bronze_quality

# Run tests in prod and export results
python uat/run_uat_tests_v2.py --env prod --export-results

# Use specific Databricks profile
python uat/run_uat_tests_v2.py --env dev --profile my-profile
```

#### Use Environment Variables

```bash
export DATABRICKS_HOST=https://dbc-xxxxx.cloud.databricks.com
export DATABRICKS_TOKEN=dapi...

python uat/run_uat_tests_v2.py --env dev
```

## 📊 Test Reports

After tests complete, a detailed report is generated including:

- ✅ **Pass count and rate**
- ❌ **Failed test details**
- ⏭️ **Skipped test explanations**
- 🔥 **Error messages and stack traces**
- ⏱️ **Execution time statistics**

### Export Test Results

Test results can be exported to Delta tables for historical tracking:

```python
runner.export_results_to_table()
# Exports to: ctl_{env}_bronze.chimeradb.uat_test_results
```

## 🔍 Test Phase Details

### Phase: setup
Validates test environment configuration:
- Unity Catalog permissions
- S3 storage access
- Required tables exist
- External service connections (Private AI)

### Phase: bronze_quality
Validates Bronze layer (S3 → Bronze) data quality:
- ⚠️ **Important**: Bronze layer uses `merge` operation, not `append`
- Validates merge behavior (updates vs duplicate inserts)
- Checks `load_ts` field
- Data integrity sampling

### Phase: silver_transformation
Validates Silver layer (Bronze → Silver) transformations:
- Type conversions (timestamps, etc.)
- PII scrubbing (names, phones, etc.)
- Conditional field redaction
- Data count consistency

### Phase: end_to_end
End-to-end integration tests:
- Complete data flow (S3 → Bronze → Silver)
- Multi-table coverage checks
- Data freshness validation
- Transformation completeness

## 📝 Important: Bronze Layer Merge Operations

**Critical Note**: Bronze layer uses `merge` loader, not `append`. This means:

1. **Cannot simply compare counts**
   ```sql
   -- ❌ Wrong approach
   SELECT COUNT(*) FROM s3_source;  -- 1000 records
   SELECT COUNT(*) FROM bronze;     -- Might be 800 (historical accumulation)
   ```

2. **Correct validation approach**
   ```sql
   -- ✅ Correct: Compare unique ID counts
   SELECT COUNT(DISTINCT id) FROM bronze;
   
   -- ✅ Verify merge behavior: Check for no duplicate IDs
   SELECT id, COUNT(*) 
   FROM bronze 
   GROUP BY id 
   HAVING COUNT(*) > 1;  -- Should return 0 rows
   ```

3. **Testing strategy**
   - Initial load: Validate unique ID count
   - Incremental load: Verify records are updated, not duplicated
   - Use `load_ts` to track update times

## 🔧 Adding Custom Tests

You can add custom tests by extending the test classes:

```python
# In tests/custom_tests.py
from .base_test import BaseTest
from typing import Tuple, Any

class CustomTests(BaseTest):
    """Custom validation tests"""
    
    def test_custom_validation(self) -> Tuple[str, Any, Any, str]:
        """Your custom validation logic"""
        try:
            # Your test logic
            result = self.spark.sql("SELECT ...").collect()
            
            if condition:
                return self._create_result(
                    "PASS", 
                    "Expected", 
                    "Actual", 
                    "Notes"
                )
            else:
                return self._create_result(
                    "FAIL",
                    "Expected",
                    "Actual",
                    "Error details"
                )
        except Exception as e:
            return self._create_result(
                "ERROR",
                "Expected",
                str(e),
                ""
            )

# Then register in uat_test_runner_v2.py
```

## 📞 Support and Troubleshooting

If you encounter issues:

1. Check Databricks connection configuration
2. Verify Catalog permissions
3. Confirm environment variables are set correctly
4. Review test logs and error messages
5. Check that test data exists in expected locations

### Common Issues

**Issue**: `Access denied` errors
- **Solution**: Verify Unity Catalog permissions for both Bronze and Silver catalogs

**Issue**: `Table not found` errors
- **Solution**: Ensure pipelines have run at least once to create tables

**Issue**: Tests time out
- **Solution**: Check cluster/serverless compute availability

## 📚 Related Documentation

- [UAT_TEST_PLAN.md](./UAT_TEST_PLAN.md) - Complete test plan with manual test cases
- [MULTI_TABLE_CONFIGURATION_GUIDE.md](../docs/MULTI_TABLE_CONFIGURATION_GUIDE.md) - Pipeline configuration guide
- [setup-databricks-developer.md](../docs/setup-databricks-developer.md) - Developer environment setup

## 🏗️ Architecture

### Modular Test Structure

Tests are organized into focused modules for maintainability:

- **base_test.py**: Common base classes, result handling
- **setup_tests.py**: Pre-flight environment checks
- **bronze_tests.py**: Bronze layer data quality validations
- **silver_tests.py**: Silver layer transformation validations
- **e2e_tests.py**: Integration and flow tests

### Benefits

✅ **Separation of concerns**: Each test category in its own module  
✅ **Easy to extend**: Add new test categories without modifying existing code  
✅ **Clear dependencies**: Base classes provide common functionality  
✅ **Parallel execution ready**: Modular design supports future parallelization  

---

**Version**: v2.0  
**Last Updated**: 2026-01-26  
**Language**: English
