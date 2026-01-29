# UAT Test Plan - Chimera Pipeline (S3 → Bronze → Silver)

**Version**: 2.0  
**Last Updated**: 2026-01-29  
**Environment**: Multi-environment (dev/stg/prod)  
**Purpose**: Validate end-to-end data pipeline integrity for production dry run

---

## 📋 Executive Summary

This comprehensive UAT test plan validates the Chimera data pipeline that reads data from S3 buckets and processes it through Bronze and Silver layers in Databricks. The goal is to ensure **data accuracy**, **data integrity**, and **system reliability** for production deployment.

### Scope
- **Source**: Chimera DB data in S3 (`s3://redpanda-ingest-raw/public/`)
- **Bronze Layer**: Raw data ingestion with merge operations
- **Silver Layer**: Transformed and enriched data for analytics
- **Tables Covered**: `callers`, `counselors`, `queue_entries` (expandable to 100+ tables)

### Success Criteria
✅ All automated tests passing with 100% success rate  
✅ Data accuracy verified across all layers  
✅ Data integrity maintained (no duplicates, no data loss)  
✅ System performance meets SLA requirements  
✅ Manual validation confirms business logic correctness

---

## 🎯 Current Test Coverage

### Automated Tests (8 Total)

#### 1. Setup Tests (4 tests) - Pre-flight Environment Validation
| Test ID | Test Name | Purpose | Pass Criteria |
|---------|-----------|---------|---------------|
| ST-01 | Catalog Permissions | Verify Unity Catalog access to Bronze and Silver catalogs | Can read tables from both catalogs |
| ST-02 | S3 Access | Verify S3 bucket access permissions | Can list files in S3 path |
| ST-03 | Required Tables Exist | Ensure all required tables exist in both layers | All 3 tables present in Bronze and Silver |
| ST-04 | Private AI Service | Verify connectivity to Private AI service | Service responds with 200 status or skip |

#### 2. Bronze Layer Tests (2 tests) - S3 → Bronze Data Quality
| Test ID | Test Name | Purpose | Pass Criteria |
|---------|-----------|---------|---------------|
| BT-01 | S3 to Bronze ID Comparison | Validate unique IDs from S3 exist in Bronze | Bronze IDs ≥ S3 IDs for all tables |
| BT-02 | Bronze Merge Behavior | Ensure no duplicate IDs (validates merge operation) | Zero duplicate IDs across all tables |

#### 3. Silver Layer Tests (2 tests) - Bronze → Silver Data Quality
| Test ID | Test Name | Purpose | Pass Criteria |
|---------|-----------|---------|---------------|
| SLT-01 | Bronze-Silver Count Comparison | Validate record counts consistency | Variance < 5% between Bronze and Silver |
| SLT-02 | Silver Data Freshness | Ensure Silver tables are updated regularly | Most recent `load_ts` < 48 hours old |

---

## 🔍 Gap Analysis - What's Missing?

After reviewing the current test suite, the following critical gaps have been identified:

### 1. **Data Accuracy Gaps** 🔴 HIGH PRIORITY
- **No field-level data validation**: Current tests only check counts and IDs, not actual data values
- **No schema validation**: Changes to source schema could go undetected
- **No data type validation**: Type mismatches could silently corrupt data
- **No null value tracking**: Unexpected nulls in critical fields not detected

### 2. **Data Integrity Gaps** 🔴 HIGH PRIORITY  
- **No referential integrity checks**: Relationships between tables (e.g., caller_id in queue_entries) not validated
- **No data consistency checks**: Cross-table consistency not verified
- **No historical data validation**: Only checking latest data, not historical accuracy

### 3. **Performance & Scale Gaps** 🟡 MEDIUM PRIORITY
- **No performance benchmarks**: Pipeline execution time not tracked
- **No volume testing**: Behavior with large data volumes not validated
- **No concurrent load testing**: Multiple pipeline runs not tested

### 4. **Operational Gaps** 🟡 MEDIUM PRIORITY
- **No failure recovery testing**: Pipeline behavior after failures not validated
- **No data retention testing**: Old data retention policies not verified
- **No monitoring/alerting validation**: No tests for Datadog integration

### 5. **Business Logic Gaps** 🟠 MEDIUM-HIGH PRIORITY
- **No PII scrubbing validation**: Silver layer PII transformations not tested
- **No VRD (data removal) validation**: Right to be forgotten functionality not comprehensively tested
- **No decryption validation**: Encrypted field handling not tested

---

## 🆕 Recommended Additional Test Cases

### Category A: Data Accuracy Tests (HIGH PRIORITY)

#### AT-01: Schema Validation Test
**Purpose**: Ensure source schema matches expected schema  
**Layer**: Bronze  
**Test Steps**:
1. Read expected schema from configuration
2. Read actual schema from Bronze tables
3. Compare column names, data types, and nullable flags
4. Report any mismatches

**Pass Criteria**: 100% schema match for all tables

**Implementation Priority**: 🔴 HIGH

#### AT-02: Data Type Consistency Test
**Purpose**: Validate data types are correct and consistent  
**Layer**: Bronze & Silver  
**Test Steps**:
1. Query sample of records from Bronze tables
2. Verify data types match schema (e.g., timestamps are timestamps, not strings)
3. Check for type conversion errors in Silver layer
4. Validate numeric fields are within expected ranges

**Pass Criteria**: All fields match expected data types, no conversion errors

**Implementation Priority**: 🔴 HIGH

#### AT-03: Critical Field Non-Null Validation
**Purpose**: Ensure critical fields are never null  
**Layer**: Bronze & Silver  
**Test Steps**:
1. Define critical fields per table (e.g., `id`, `created_at`, `caller_id`)
2. Query tables for null values in these fields
3. Report count of null values found

**Pass Criteria**: Zero null values in critical fields

**Implementation Priority**: 🔴 HIGH

#### AT-04: Field-Level Data Sampling
**Purpose**: Validate actual data values make sense  
**Layer**: Bronze & Silver  
**Test Steps**:
1. Sample 100 random records from each table
2. Validate field patterns (e.g., email format, phone format)
3. Check for obviously corrupt data (e.g., negative timestamps)
4. Verify enum fields contain valid values

**Pass Criteria**: 95% of sampled records pass validation rules

**Implementation Priority**: 🟡 MEDIUM

#### AT-05: Data Range Validation
**Purpose**: Ensure numeric and date fields are within reasonable ranges  
**Layer**: Bronze & Silver  
**Test Steps**:
1. Query min/max values for numeric fields
2. Query min/max values for timestamp fields
3. Validate against expected business ranges
4. Flag outliers for review

**Pass Criteria**: All values within expected ranges or documented exceptions

**Implementation Priority**: 🟡 MEDIUM

---

### Category B: Data Integrity Tests (HIGH PRIORITY)

#### IT-01: Referential Integrity Test
**Purpose**: Validate foreign key relationships between tables  
**Layer**: Silver  
**Test Steps**:
1. Identify foreign key relationships (e.g., `queue_entries.caller_id` → `callers.id`)
2. Query for orphaned records (references that don't exist)
3. Report count of orphaned records per relationship
4. Sample orphaned records for investigation

**Pass Criteria**: Zero orphaned records OR documented expected orphans < 0.1%

**Implementation Priority**: 🔴 HIGH

#### IT-02: Cross-Table Count Consistency
**Purpose**: Validate related record counts are consistent  
**Layer**: Silver  
**Test Steps**:
1. Count active callers in `callers` table
2. Count distinct caller_ids in `queue_entries` table
3. Verify queue_entries.caller_id count ≤ callers count
4. Report discrepancies

**Pass Criteria**: All cross-table counts are logically consistent

**Implementation Priority**: 🔴 HIGH

#### IT-03: Duplicate Detection Across Layers
**Purpose**: Ensure merge operations don't create hidden duplicates  
**Layer**: Bronze & Silver  
**Test Steps**:
1. For each table, compute hash of all columns except `load_ts`
2. Group by hash to find semantically duplicate records
3. Report count of duplicate groups
4. Sample duplicates for investigation

**Pass Criteria**: Zero semantic duplicates (records with same data but different load_ts)

**Implementation Priority**: 🟡 MEDIUM

#### IT-04: Data Completeness Check
**Purpose**: Ensure no data loss during pipeline execution  
**Layer**: Bronze → Silver  
**Test Steps**:
1. Count distinct IDs in Bronze for time period T
2. Count distinct IDs in Silver for same time period T
3. Calculate completeness ratio (Silver/Bronze)
4. Report missing IDs if completeness < 95%

**Pass Criteria**: Completeness ratio ≥ 95% for all tables

**Implementation Priority**: 🔴 HIGH

#### IT-05: Historical Data Stability
**Purpose**: Ensure old data doesn't get corrupted by new loads  
**Layer**: Bronze & Silver  
**Test Steps**:
1. Query records older than 7 days
2. Compare hash of these records with previous test run
3. Report any records that changed unexpectedly
4. Validate only `load_ts` should change for merge operations

**Pass Criteria**: Historical records unchanged except for expected fields

**Implementation Priority**: 🟡 MEDIUM

---

### Category C: Transformation Logic Tests (MEDIUM-HIGH PRIORITY)

#### TL-01: VRD Filter Validation
**Purpose**: Verify "right to be forgotten" data removal works correctly  
**Layer**: Bronze  
**Test Steps**:
1. Identify records marked for VRD removal in source
2. Verify these records are filtered out in Bronze
3. Count VRD-filtered records
4. Ensure filter is applied consistently across all tables

**Pass Criteria**: 100% of VRD-marked records are filtered out

**Implementation Priority**: 🟠 MEDIUM-HIGH

#### TL-02: Load Timestamp Validation
**Purpose**: Ensure `load_ts` is populated correctly  
**Layer**: Bronze & Silver  
**Test Steps**:
1. Query records from latest load batch
2. Verify all records have `load_ts` populated
3. Verify `load_ts` is within reasonable time window (e.g., within last hour)
4. Check for records with future timestamps

**Pass Criteria**: 100% of records have valid `load_ts`, none in future

**Implementation Priority**: 🟡 MEDIUM

#### TL-03: PII Scrubbing Validation
**Purpose**: Verify sensitive data is properly scrubbed in Silver layer  
**Layer**: Silver  
**Test Steps**:
1. Identify PII fields (configured for scrubbing)
2. Sample records from Silver layer
3. Verify PII fields are scrubbed/anonymized
4. Ensure scrubbing is consistent and reversible where needed

**Pass Criteria**: 100% of PII fields properly scrubbed

**Implementation Priority**: 🟠 MEDIUM-HIGH (when PII scrubbing is implemented)

#### TL-04: Decryption Validation
**Purpose**: Verify encrypted fields are decrypted correctly  
**Layer**: Silver  
**Test Steps**:
1. Identify encrypted fields in Bronze
2. Verify these fields are decrypted in Silver
3. Sample records to validate decryption
4. Check for decryption errors

**Pass Criteria**: 100% of encrypted fields successfully decrypted

**Implementation Priority**: 🟠 MEDIUM-HIGH (when decryption is implemented)

---

### Category D: Performance & Scale Tests (MEDIUM PRIORITY)

#### PT-01: Pipeline Execution Time Tracking
**Purpose**: Establish performance benchmarks and detect degradation  
**Layer**: All  
**Test Steps**:
1. Record start time of pipeline execution
2. Record end time and calculate duration
3. Compare against baseline/SLA (e.g., < 30 minutes for full load)
4. Track duration over time for trend analysis

**Pass Criteria**: Execution time < defined SLA threshold

**Implementation Priority**: 🟡 MEDIUM

#### PT-02: Large Volume Processing Test
**Purpose**: Validate pipeline handles large data volumes  
**Layer**: Bronze & Silver  
**Test Steps**:
1. Identify tables with > 1M records
2. Verify pipeline processes these tables successfully
3. Check for memory/timeout errors
4. Validate data quality same as smaller tables

**Pass Criteria**: Large tables process successfully with same quality as small tables

**Implementation Priority**: 🟡 MEDIUM

#### PT-03: Incremental Load Validation
**Purpose**: Ensure incremental loads work correctly  
**Layer**: Bronze  
**Test Steps**:
1. Record current record counts
2. Trigger incremental load with new data
3. Verify only new records are added (for append mode)
4. Verify records are updated (for merge mode)
5. Ensure no historical data is affected

**Pass Criteria**: Only expected new/updated records affected

**Implementation Priority**: 🟡 MEDIUM

#### PT-04: Concurrent Pipeline Execution Test
**Purpose**: Validate multiple pipelines can run concurrently  
**Layer**: All  
**Test Steps**:
1. Trigger multiple pipeline runs for different tables
2. Monitor for resource contention
3. Verify all runs complete successfully
4. Check for data corruption from concurrent writes

**Pass Criteria**: All concurrent runs succeed without errors or data corruption

**Implementation Priority**: 🟢 LOW

---

### Category E: Failure Recovery Tests (MEDIUM PRIORITY)

#### FR-01: Pipeline Restart Test
**Purpose**: Validate pipeline can restart after failure  
**Layer**: All  
**Test Steps**:
1. Trigger pipeline run
2. Simulate failure (e.g., kill process mid-run)
3. Restart pipeline
4. Verify pipeline resumes correctly
5. Check for duplicate or missing data

**Pass Criteria**: Pipeline resumes and completes successfully, no data issues

**Implementation Priority**: 🟡 MEDIUM

#### FR-02: Corrupted Source Data Handling
**Purpose**: Validate pipeline handles bad source data gracefully  
**Layer**: Bronze  
**Test Steps**:
1. Introduce malformed JSON in S3 source
2. Trigger pipeline run
3. Verify pipeline logs error appropriately
4. Check that good records are still processed
5. Ensure corrupted records are quarantined/logged

**Pass Criteria**: Pipeline continues processing good records, bad records handled gracefully

**Implementation Priority**: 🟡 MEDIUM

#### FR-03: Missing Source File Handling
**Purpose**: Validate pipeline handles missing source files  
**Layer**: Bronze  
**Test Steps**:
1. Remove expected source files from S3
2. Trigger pipeline run
3. Verify appropriate error handling
4. Ensure pipeline doesn't crash

**Pass Criteria**: Pipeline logs clear error, doesn't crash, existing data not corrupted

**Implementation Priority**: 🟢 LOW

---

### Category F: End-to-End Integration Tests (HIGH PRIORITY)

#### E2E-01: Full Pipeline Flow Test
**Purpose**: Validate complete S3 → Bronze → Silver flow  
**Layer**: All  
**Test Steps**:
1. Upload fresh data to S3
2. Trigger Bronze pipeline
3. Verify data appears in Bronze with correct transformations
4. Trigger Silver pipeline
5. Verify data appears in Silver with correct transformations
6. Perform end-to-end data quality checks

**Pass Criteria**: Data flows correctly through all layers with all transformations applied

**Implementation Priority**: 🔴 HIGH

#### E2E-02: Multi-Table Orchestration Test
**Purpose**: Validate all tables process correctly in single job  
**Layer**: All  
**Test Steps**:
1. Trigger orchestration job for all 3 tables
2. Verify all Bronze pipelines complete successfully
3. Verify all Silver pipelines complete successfully
4. Check for any table-specific failures
5. Validate dependencies are respected

**Pass Criteria**: All tables process successfully in correct order

**Implementation Priority**: 🔴 HIGH

#### E2E-03: Environment Promotion Test
**Purpose**: Validate configuration works across environments  
**Layer**: All  
**Test Steps**:
1. Run full test suite in dev environment
2. Promote to staging environment
3. Run full test suite in staging
4. Compare results to ensure consistency
5. Validate environment-specific configurations

**Pass Criteria**: Tests pass consistently across environments

**Implementation Priority**: 🟡 MEDIUM

---

## 📊 Test Execution Strategy

### Automated vs Manual Testing

#### Automated Tests (Priority for Implementation)
✅ **Phase 1 (Immediate)** - Implement before dry run:
- AT-01: Schema Validation
- AT-02: Data Type Consistency
- AT-03: Critical Field Non-Null
- IT-01: Referential Integrity
- IT-02: Cross-Table Count Consistency
- IT-04: Data Completeness Check
- E2E-01: Full Pipeline Flow Test
- E2E-02: Multi-Table Orchestration Test

✅ **Phase 2 (Post dry run)** - Implement for production readiness:
- AT-04: Field-Level Data Sampling
- AT-05: Data Range Validation
- IT-03: Duplicate Detection Across Layers
- IT-05: Historical Data Stability
- TL-01: VRD Filter Validation
- TL-02: Load Timestamp Validation
- PT-01: Pipeline Execution Time Tracking
- PT-02: Large Volume Processing Test

✅ **Phase 3 (Future enhancements)**:
- All remaining tests

#### Manual Tests (One-time or periodic validation)
These tests should be performed manually during initial deployment and periodically:

1. **Business Logic Review**: Manual review of sample records to ensure business rules are correctly applied
2. **Data Quality Spot Checks**: Random sampling and manual validation of data quality
3. **User Acceptance**: Stakeholder validation of end results
4. **Documentation Review**: Ensure all configurations and processes are documented

---

## 🎯 Dry Run Test Execution Plan

### Pre-Dry Run Checklist
- [ ] All Phase 1 automated tests implemented
- [ ] Test environment configured (dev/staging)
- [ ] Test data prepared in S3
- [ ] All required permissions granted
- [ ] Monitoring/logging infrastructure ready
- [ ] Rollback plan documented

### Dry Run Test Sequence
1. **Environment Setup** (10 min)
   - Run setup tests (ST-01 through ST-04)
   - Verify all green before proceeding

2. **Bronze Layer Validation** (30 min)
   - Run Bronze automated tests
   - Execute AT-01, AT-02, AT-03
   - Execute BT-01, BT-02
   - Perform manual spot checks

3. **Silver Layer Validation** (30 min)
   - Run Silver automated tests
   - Execute IT-01, IT-02, IT-04
   - Execute SLT-01, SLT-02
   - Perform manual spot checks

4. **End-to-End Validation** (30 min)
   - Execute E2E-01 and E2E-02
   - Monitor pipeline execution
   - Review logs and metrics

5. **Results Analysis & Reporting** (20 min)
   - Generate test report
   - Document any failures
   - Create action items for issues found

### Success Criteria for Dry Run
✅ All Phase 1 automated tests pass  
✅ Data accuracy validated (no schema mismatches, no type errors)  
✅ Data integrity maintained (no missing data, no duplicates)  
✅ Performance acceptable (within SLA)  
✅ No critical errors in logs  
✅ Manual validation confirms business logic correctness

### Post-Dry Run Actions
- Document lessons learned
- Implement fixes for any issues found
- Update test plan based on findings
- Plan production deployment

---

## 📈 Continuous Improvement

### Test Metrics to Track
- Test pass rate over time
- Test execution time trends
- Data quality metrics (null rates, duplicate rates, etc.)
- Pipeline performance metrics
- Failure rates and MTTR (Mean Time To Recovery)

### Regular Reviews
- **Weekly**: Review test results and failure patterns
- **Monthly**: Update test plan based on production issues
- **Quarterly**: Comprehensive test coverage review

### Adding New Tests
When adding new tables or features:
1. Update `tables.yml` configuration
2. Add table-specific tests if needed
3. Update this test plan document
4. Run full test suite before production deployment

---

## 🔗 Related Documentation
- [UAT Framework README](./README.md) - Implementation details and usage
- [Multi-Table Configuration Guide](../../docs/MULTI_TABLE_CONFIGURATION_GUIDE.md) - Pipeline configuration
- [Bronze Pipeline Gap Analysis](../../docs/bronze-pipeline-production-readiness-gap-analysis.md) - Production readiness analysis

---

## 📝 Version History
| Version | Date | Author | Changes |
|---------|------|--------|---------|
| 1.0 | 2026-01-26 | Initial Team | Created initial UAT framework with 8 automated tests |
| 2.0 | 2026-01-29 | AI Assistant | Comprehensive gap analysis and additional test recommendations |

---

## 📧 Contact & Support
For questions or issues with this test plan:
- Review [UAT Framework README](./README.md) for implementation details
- Check existing documentation in `/docs` directory
- Raise issues in project management system
