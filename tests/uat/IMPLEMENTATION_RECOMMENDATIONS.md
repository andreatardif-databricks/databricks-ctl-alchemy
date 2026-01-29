# UAT Test Plan - Implementation Recommendations

**Date**: 2026-01-29  
**Priority**: Action items for dry run preparation

---

## 🎯 Executive Summary

Based on the comprehensive UAT test plan review, we identified **24 additional test cases** across 6 categories. This document provides prioritized recommendations for implementation before the production dry run.

---

## 🔴 Phase 1: Critical Tests for Dry Run (Implement Immediately)

These **8 tests** are CRITICAL for ensuring data accuracy and integrity during the dry run. They address the most significant gaps in the current test coverage.

### 1. Schema Validation Test (AT-01)
**Why Critical**: Source schema changes could silently corrupt data  
**Estimated Effort**: 2 hours  
**Implementation**:
```python
def test_schema_validation(self) -> tuple[str, Any, Any, str]:
    """Validate Bronze table schemas match expected schema"""
    expected_schemas = {
        'callers': ['id', 'created_at', 'updated_at', ...],
        'counselors': ['id', 'created_at', 'updated_at', ...],
        'queue_entries': ['id', 'caller_id', 'counselor_id', ...]
    }
    
    for table, expected_cols in expected_schemas.items():
        actual_cols = [f.name for f in self.spark.table(f"{self.bronze_catalog}.{self.schema}.{table}").schema.fields]
        missing = set(expected_cols) - set(actual_cols)
        extra = set(actual_cols) - set(expected_cols)
        # Report mismatches
```

### 2. Data Type Consistency Test (AT-02)
**Why Critical**: Type mismatches can cause downstream failures  
**Estimated Effort**: 2 hours  
**Implementation**:
```python
def test_data_type_consistency(self) -> tuple[str, Any, Any, str]:
    """Validate data types are correct"""
    type_validations = {
        'callers': {'id': 'string', 'created_at': 'timestamp'},
        # ... more tables
    }
    
    for table, expected_types in type_validations.items():
        schema = self.spark.table(f"{self.bronze_catalog}.{self.schema}.{table}").schema
        for field in schema.fields:
            if field.name in expected_types:
                # Validate type matches
```

### 3. Critical Field Non-Null Validation (AT-03)
**Why Critical**: Null values in critical fields break business logic  
**Estimated Effort**: 1.5 hours  
**Implementation**:
```python
def test_critical_fields_non_null(self) -> tuple[str, Any, Any, str]:
    """Ensure critical fields are never null"""
    critical_fields = {
        'callers': ['id', 'created_at'],
        'counselors': ['id', 'created_at'],
        'queue_entries': ['id', 'caller_id', 'created_at']
    }
    
    results = []
    for table, fields in critical_fields.items():
        for field in fields:
            null_count = self.spark.sql(f"""
                SELECT COUNT(*) as cnt 
                FROM {self.bronze_catalog}.{self.schema}.{table} 
                WHERE {field} IS NULL
            """).collect()[0]['cnt']
            # Report if null_count > 0
```

### 4. Referential Integrity Test (IT-01)
**Why Critical**: Orphaned records indicate data loss or corruption  
**Estimated Effort**: 3 hours  
**Implementation**:
```python
def test_referential_integrity(self) -> tuple[str, Any, Any, str]:
    """Validate foreign key relationships"""
    # Example: queue_entries.caller_id -> callers.id
    orphaned = self.spark.sql(f"""
        SELECT qe.id, qe.caller_id
        FROM {self.silver_catalog}.{self.schema}.queue_entries qe
        LEFT JOIN {self.silver_catalog}.{self.schema}.callers c
        ON qe.caller_id = c.id
        WHERE c.id IS NULL AND qe.caller_id IS NOT NULL
    """)
    
    orphaned_count = orphaned.count()
    # Report orphaned records
```

### 5. Cross-Table Count Consistency (IT-02)
**Why Critical**: Inconsistent counts indicate data pipeline issues  
**Estimated Effort**: 2 hours  
**Implementation**:
```python
def test_cross_table_count_consistency(self) -> tuple[str, Any, Any, str]:
    """Validate related record counts are consistent"""
    callers_count = self.spark.sql(f"""
        SELECT COUNT(DISTINCT id) as cnt 
        FROM {self.silver_catalog}.{self.schema}.callers
    """).collect()[0]['cnt']
    
    queue_callers_count = self.spark.sql(f"""
        SELECT COUNT(DISTINCT caller_id) as cnt 
        FROM {self.silver_catalog}.{self.schema}.queue_entries
        WHERE caller_id IS NOT NULL
    """).collect()[0]['cnt']
    
    # queue_callers_count should be <= callers_count
```

### 6. Data Completeness Check (IT-04)
**Why Critical**: Data loss during transformation is unacceptable  
**Estimated Effort**: 2 hours  
**Implementation**:
```python
def test_data_completeness(self) -> tuple[str, Any, Any, str]:
    """Ensure no data loss during Bronze → Silver"""
    results = []
    for table in self.table_names:
        bronze_ids = self.spark.sql(f"""
            SELECT COUNT(DISTINCT id) as cnt
            FROM {self.bronze_catalog}.{self.schema}.{table}
        """).collect()[0]['cnt']
        
        silver_ids = self.spark.sql(f"""
            SELECT COUNT(DISTINCT id) as cnt
            FROM {self.silver_catalog}.{self.schema}.{table}
        """).collect()[0]['cnt']
        
        completeness = (silver_ids / bronze_ids * 100) if bronze_ids > 0 else 0
        # Flag if completeness < 95%
```

### 7. Full Pipeline Flow Test (E2E-01)
**Why Critical**: End-to-end validation is essential for production confidence  
**Estimated Effort**: 4 hours  
**Implementation**:
```python
def test_full_pipeline_flow(self) -> tuple[str, Any, Any, str]:
    """Validate complete S3 → Bronze → Silver flow"""
    # 1. Record baseline counts
    # 2. Upload test data to S3
    # 3. Trigger Bronze pipeline (or wait for scheduled run)
    # 4. Verify Bronze has new data
    # 5. Trigger Silver pipeline
    # 6. Verify Silver has new data
    # 7. Run all data quality checks
    # Note: May require manual pipeline triggering
```

### 8. Multi-Table Orchestration Test (E2E-02)
**Why Critical**: Validates production job will handle all tables  
**Estimated Effort**: 2 hours  
**Implementation**:
```python
def test_multi_table_orchestration(self) -> tuple[str, Any, Any, str]:
    """Validate all tables process correctly"""
    # Check that all 3 tables have recent data
    results = []
    for table in self.table_names:
        # Check Bronze table has data from last run
        # Check Silver table has data from last run
        # Verify load_ts is recent
```

**Total Phase 1 Effort**: ~18.5 hours (2-3 days for one developer)

---

## 🟡 Phase 2: Important Tests for Production Readiness

Implement these **8 tests** after successful dry run but before production deployment.

### Priority Order:
1. **AT-04**: Field-Level Data Sampling (3 hours)
2. **AT-05**: Data Range Validation (2 hours)
3. **IT-03**: Duplicate Detection Across Layers (2.5 hours)
4. **IT-05**: Historical Data Stability (3 hours)
5. **TL-01**: VRD Filter Validation (2 hours)
6. **TL-02**: Load Timestamp Validation (1.5 hours)
7. **PT-01**: Pipeline Execution Time Tracking (2 hours)
8. **PT-02**: Large Volume Processing Test (3 hours)

**Total Phase 2 Effort**: ~19 hours (2-3 days)

---

## 🟢 Phase 3: Future Enhancements

Lower priority tests that can be implemented over time:
- TL-03: PII Scrubbing Validation (when PII scrubbing is implemented)
- TL-04: Decryption Validation (when decryption is implemented)
- PT-03: Incremental Load Validation
- PT-04: Concurrent Pipeline Execution Test
- FR-01: Pipeline Restart Test
- FR-02: Corrupted Source Data Handling
- FR-03: Missing Source File Handling
- E2E-03: Environment Promotion Test

---

## 📋 Implementation Checklist

### Step 1: Review Current Framework
- [x] Review existing UAT test structure
- [x] Understand BaseTest class and test patterns
- [x] Review test runner implementation

### Step 2: Add New Test Classes
- [ ] Create `tests/accuracy_tests.py` for AT-01 through AT-05
- [ ] Create `tests/integrity_tests.py` for IT-01 through IT-05
- [ ] Create `tests/e2e_tests.py` for E2E-01 through E2E-03
- [ ] Update `tests/__init__.py` to export new test classes

### Step 3: Update Test Runner
- [ ] Add new test phases to `uat_test_runner.py`:
  - `accuracy_validation` phase
  - `integrity_validation` phase
  - `e2e_validation` phase
- [ ] Update `run_all_tests()` to include new phases
- [ ] Update README.md with new test documentation

### Step 4: Create Test Configuration
- [ ] Create `tests/test_config.yml` with:
  - Expected schemas per table
  - Critical fields per table
  - Foreign key relationships
  - Data validation rules

### Step 5: Testing & Validation
- [ ] Test new test classes in dev environment
- [ ] Verify all new tests run correctly
- [ ] Update documentation with results
- [ ] Create test data fixtures if needed

### Step 6: Documentation
- [ ] Update UAT_TEST_PLAN.md with implementation status
- [ ] Document any deviations from plan
- [ ] Create troubleshooting guide
- [ ] Update README.md

---

## 🎯 Quick Start: Implementing First Test

Here's a complete example of implementing AT-03 (Critical Field Non-Null Validation):

### 1. Create new test file: `tests/accuracy_tests.py`

```python
"""
Accuracy Tests
==============
Data accuracy validation tests for Bronze and Silver layers.
"""

from typing import Any
from .base_test import BaseTest


class AccuracyTests(BaseTest):
    """Data accuracy validation tests"""

    def __init__(self, env: str, spark, dbutils=None):
        super().__init__(env, spark, dbutils)
        # Critical fields that should never be null
        self.critical_fields = {
            'callers': ['id', 'created_at'],
            'counselors': ['id', 'created_at'],
            'queue_entries': ['id', 'caller_id', 'created_at']
        }

    def test_critical_fields_non_null(self) -> tuple[str, Any, Any, str]:
        """
        Test that critical fields are never null in Bronze layer
        
        Validates:
        - Primary key (id) is never null
        - Required timestamp fields are populated
        - Foreign keys are not null (where expected)
        """
        results = []
        failed_checks = []

        for table_name, fields in self.critical_fields.items():
            for field in fields:
                try:
                    # Count null values
                    query = f"""
                        SELECT COUNT(*) as null_count
                        FROM {self.bronze_catalog}.{self.schema}.{table_name}
                        WHERE {field} IS NULL
                    """  # noqa: S608
                    
                    null_count = self.spark.sql(query).collect()[0]['null_count']
                    
                    if null_count == 0:
                        results.append(f"{table_name}.{field}: ✓ No nulls")
                    else:
                        results.append(
                            f"{table_name}.{field}: ✗ {null_count} null values found!"
                        )
                        failed_checks.append(f"{table_name}.{field}")
                
                except Exception as e:
                    results.append(f"{table_name}.{field}: ERROR - {str(e)[:100]}")
                    failed_checks.append(f"{table_name}.{field}")

        notes = "\n".join(results)

        if len(failed_checks) == 0:
            return self._create_result(
                "PASS",
                "All critical fields populated",
                "All critical fields populated",
                notes
            )
        else:
            return self._create_result(
                "FAIL",
                "No null values in critical fields",
                f"{len(failed_checks)} fields have nulls",
                notes
            )
```

### 2. Update `tests/__init__.py`

```python
"""UAT Test Package"""

from .accuracy_tests import AccuracyTests
from .base_test import BaseTest, TestResult
from .bronze_test import BronzeLayerTests
from .setup_test import SetupTests
from .silver_test import SilverLayerTests

__all__ = [
    "BaseTest",
    "TestResult",
    "SetupTests",
    "BronzeLayerTests",
    "SilverLayerTests",
    "AccuracyTests",  # New
]
```

### 3. Update `uat_test_runner.py` to add the test

```python
# In __init__ method, add:
self.accuracy_tests = AccuracyTests(env, self.spark, dbutils)

# In run_phase method, add new phase:
phase_tests = {
    "setup": [...],
    "bronze_quality": [...],
    "silver": [...],
    "accuracy_validation": [  # New phase
        (
            self.accuracy_tests.test_critical_fields_non_null,
            "Critical Fields Non-Null Validation"
        ),
    ],
}
```

### 4. Test it

```python
# In Databricks notebook
runner = UATTestRunner(env="dev")
runner.run_phase("accuracy_validation")
runner.generate_report()
```

---

## 📊 Expected Outcomes

### After Phase 1 Implementation:
✅ **13 total automated tests** (8 current + 5 new critical tests)  
✅ **Confidence in data accuracy** - Schema, types, and null handling validated  
✅ **Confidence in data integrity** - Referential integrity and completeness validated  
✅ **End-to-end validation** - Full pipeline flow tested  
✅ **Ready for dry run** - Critical gaps addressed

### After Phase 2 Implementation:
✅ **21 total automated tests**  
✅ **Production-ready** - Comprehensive validation coverage  
✅ **Performance monitoring** - Execution time tracking  
✅ **Historical data validation** - Data stability confirmed

### Long-term Benefits:
✅ **Early issue detection** - Problems caught before production  
✅ **Faster debugging** - Clear test failures point to root cause  
✅ **Reduced manual testing** - Automation saves time  
✅ **Increased confidence** - Comprehensive validation provides assurance  
✅ **Documentation** - Tests serve as living documentation

---

## 🚨 Risk Mitigation

### Risk: Not enough time before dry run
**Mitigation**: Focus on Phase 1 tests only. These 8 tests address the most critical gaps.

### Risk: Tests fail in dry run
**Mitigation**: Each test provides detailed failure information. Use notes to debug issues quickly.

### Risk: False positives
**Mitigation**: Tests include tolerance thresholds (e.g., 5% variance, 95% completeness). Adjust thresholds based on business requirements.

### Risk: Performance impact
**Mitigation**: Tests run on separate compute. Schedule during off-peak hours if needed.

---

## 📞 Support

For questions during implementation:
1. Review [UAT_TEST_PLAN.md](./UAT_TEST_PLAN.md) for detailed test specifications
2. Check [README.md](./README.md) for framework usage
3. Examine existing test implementations in `tests/` directory
4. Refer to [MULTI_TABLE_CONFIGURATION_GUIDE.md](../../docs/MULTI_TABLE_CONFIGURATION_GUIDE.md) for pipeline configuration

---

**Document Version**: 1.0  
**Last Updated**: 2026-01-29  
**Author**: AI Assistant (UAT Review)
