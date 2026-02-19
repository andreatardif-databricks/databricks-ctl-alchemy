# 🛡️ Unit Test Audit

**Pull Request:** #86 - Configure Auto Loader rescued data column for Bronze layer  
**Date:** February 19, 2026  
**Scope:** All unit tests added in the PR (21 test files, ~3,500 lines of test code)

---

## Summary: **NEEDS IMPROVEMENT** ⚠️

**Test Confidence Level:** 65/100

The test suite demonstrates **strong fundamentals** with excellent cryptographic testing, comprehensive edge case handling, and appropriate use of real Spark operations. However, **critical business logic gaps** prevent full confidence in production deployment:

1. ✅ **Strengths:** Real crypto testing, schema validation, null handling, security boundaries
2. ⚠️ **Moderate:** Config validation, transformer logic, data integrity checks
3. ❌ **Weak:** End-to-end pipeline flows, streaming behavior, CDC deduplication verification, performance validation

**Recommendation:** Address critical gaps (especially CDC/streaming validation and deduplication logic) before merging to production.

---

## Critical Gaps

### 🔴 **CRITICAL: CDC Deduplication Not Actually Tested**

**File:** `tests/unit/merge_loader_test.py`

**Issue:**  
The test claims to verify "deduplication logic" but **does NOT test the actual MergeLoader or CDC apply_changes**. It only tests a manual simulation using window functions.

**Evidence:**
```python
# Lines 98-128: test_deduplication_logic_with_1000_records
def test_deduplication_logic_with_1000_records(...):
    """Test deduplication logic using window functions on 1000 records.
    
    This simulates the expected behavior of CDC apply_changes...
    """
    # PROBLEM: This is a SIMULATION, not testing real CDC behavior
    window_spec = Window.partitionBy("id").orderBy(desc("enqueue_time"))
    deduped = (
        duplicate_data_1000.withColumn("rn", row_number().over(window_spec))
        .filter("rn = 1")
        .drop("rn")
    )
```

**Why This Matters:**  
- The real MergeLoader (lines 63-71 in `merge_loader.py`) uses `StreamingTableBuilder.register_cdc_flow()` with `apply_as_deletes="false"` (hardcoded per memory).
- **We never verify that:**
  - The CDC flow is registered correctly
  - Primary keys are passed correctly
  - `sequence_by` ordering works as expected
  - Quarantine tables are created for Silver layer
  - The hardcoded `apply_as_deletes="false"` is actually applied

**Impact:** **HIGH** - Production CDC flows could silently fail or behave incorrectly.

**Suggested Fix:**
```python
def test_merge_loader_registers_cdc_flow_correctly():
    """Verify MergeLoader calls StreamingTableBuilder.register_cdc_flow with correct params"""
    config = PipelineConfig(
        table="test_table",
        catalog="catalog", 
        schema="schema",
        primary_keys=["id"],
        sequence_by="enqueue_time",
        loader="merge"
    )
    
    with patch.object(StreamingTableBuilder, 'register_cdc_flow') as mock_cdc:
        loader = MergeLoader(config)
        loader.build_and_register(reader=Mock(), transformer=None)
        
        # Verify CDC flow was called with exact parameters
        mock_cdc.assert_called_once()
        call_kwargs = mock_cdc.call_args[1]
        
        # CRITICAL ASSERTIONS:
        assert call_kwargs['primary_keys'] == ["id"], "Primary keys must match config"
        assert call_kwargs['sequence_by'] == "enqueue_time", "Sequence column must match"
        assert call_kwargs['target'] == "catalog.schema.test_table"
        # Verify the hardcoded safety setting per memory
        # (This would require checking streaming_table_builder.py implementation)

def test_merge_loader_creates_quarantine_table_for_silver():
    """Verify quarantine table is ONLY created for Silver layer"""
    # Test that Bronze layer does NOT create quarantine
    # Test that Silver layer DOES create quarantine with error_details IS NOT NULL filter
    ...
```

---

### 🟡 **Missed Scenario: Rescued Data Column Integration**

**File:** `tests/unit/json_cloudfiles_reader_test.py`

**Issue:**  
All tests are **fully mocked** - they never verify that real Spark Auto Loader actually respects the `rescuedDataColumn` setting.

**Evidence:**
```python
# Lines 47-62: Everything is mocked
with mock.patch("reader.readers.json_cloudfiles_reader.SparkSession") as mock_spark:
    mock_read_stream = mock.Mock()
    mock_format = mock.Mock()
    mock_option_chain = mock.Mock()
    # ... never calls real Spark
```

**Why This Matters:**  
Per the repository memory: *"Bronze layer tables use expect_all (non-dropping) with no_rescued_data expectation to alert on malformed records without losing data"*

**We never test:**
- That `_rescued_data` column actually appears in the output DataFrame
- That malformed JSON actually goes into `_rescued_data` instead of being dropped
- Integration with the DLT `no_rescued_data` expectation

**Impact:** **MEDIUM** - We could have correct config but malformed data loss due to integration issues.

**Suggested Fix:**
```python
def test_rescued_data_column_captures_malformed_json():
    """INTEGRATION TEST: Verify malformed JSON is captured in _rescued_data column"""
    # Create temp directory with mix of valid/invalid JSON
    with tempfile.TemporaryDirectory() as tmp_dir:
        # Write valid JSON
        with open(f"{tmp_dir}/valid.json", "w") as f:
            f.write('{"id": 1, "name": "Alice"}\n')
        
        # Write MALFORMED JSON (should go to _rescued_data)
        with open(f"{tmp_dir}/invalid.json", "w") as f:
            f.write('{"id": 2, "name": BROKEN}\n')  # Missing quotes
        
        config = PipelineConfig(
            catalog="test",
            schema="test", 
            table="test",
            source_path=tmp_dir,
            reader_type="json"
        )
        
        reader = JSONCloudFilesReader(config)
        df = reader.read()
        
        # Trigger micro-batch processing
        query = df.writeStream.format("memory").queryName("test").start()
        query.processAllAvailable()
        
        result = spark.sql("SELECT * FROM test")
        
        # ASSERTIONS:
        assert "_rescued_data" in result.columns, "Rescued data column must exist"
        
        # Valid row should have NULL _rescued_data
        valid_row = result.filter("id = 1").select("_rescued_data").collect()[0][0]
        assert valid_row is None, "Valid JSON should have null _rescued_data"
        
        # Invalid row should have non-null _rescued_data
        invalid_rows = result.filter("_rescued_data IS NOT NULL").count()
        assert invalid_rows == 1, "Malformed JSON should be in _rescued_data"
        
        query.stop()
```

---

### 🔴 **Weak Assertion: "rescuedDataColumn option should be set"**

**File:** `tests/unit/json_cloudfiles_reader_test.py` (Lines 72-77)

**Issue:**  
The assertion only checks that *some* call to `option()` had the right arguments, but doesn't verify:
- Order of option calls (rescuedDataColumn could be set, then overridden)
- That it's the FINAL value used by Spark
- That other conflicting options aren't also set

**Current Code:**
```python
rescued_data_calls = [
    call for call in mock_option_chain.option.call_args_list
    if len(call[0]) >= 2 and call[0][0] == "cloudFiles.rescuedDataColumn"
]
assert len(rescued_data_calls) > 0, "cloudFiles.rescuedDataColumn option should be set"
```

**Better Assertion:**
```python
# Get the LAST call to option() with rescuedDataColumn
rescued_calls = [
    call for call in mock_option_chain.option.call_args_list
    if call[0][0] == "cloudFiles.rescuedDataColumn"
]
assert len(rescued_calls) == 1, "rescuedDataColumn should be set exactly once"
assert rescued_calls[-1][0][1] == "_rescued_data", "LAST value must be _rescued_data"

# Also verify load() was called AFTER option() chain
assert mock_option_chain.option.call_count > 0
assert mock_option_chain.load.call_count == 1
# Verify load was called after all options
assert mock_option_chain.method_calls[-1][0] == 'load'
```

---

### 🟡 **Missing: Transformer Pipeline Composition**

**Files:** All transformer tests

**Issue:**  
Each transformer is tested in isolation, but **never as a pipeline**.

**Missing Test Scenarios:**
```python
def test_transformer_pipeline_preserves_all_columns():
    """Verify chaining transformers doesn't drop columns"""
    config = PipelineConfig(
        table="test",
        transformers=["load_timestamp", "type_cast", "decryption"],
        # ... transformer configs
    )
    
    df = create_test_dataframe()
    original_columns = set(df.columns)
    
    pipeline = TransformerPipeline(config)
    result = pipeline.transform(df)
    
    # All original columns plus new ones should exist
    assert original_columns.issubset(set(result.columns))

def test_transformer_order_matters():
    """Verify transformer order affects output"""
    # Example: type_cast BEFORE decryption vs AFTER
    # Should they produce different results? Test both orders.
    ...

def test_transformers_with_null_propagation():
    """Verify nulls propagate correctly through transformer chain"""
    # If column A is null, does type_cast → load_timestamp → decryption
    # produce expected null handling at each stage?
    ...
```

---

### 🔴 **CRITICAL: No Performance Validation**

**Issue:** Tests use small datasets (1000 rows max) but make no assertions about performance characteristics.

**Missing Tests:**
```python
@pytest.mark.benchmark
def test_deduplication_performance_at_scale():
    """Verify deduplication completes within acceptable time for production volumes"""
    # Bronze layer may have millions of duplicates per run
    duplicate_data = generate_duplicates(row_count=10_000_000)  # 10M rows
    
    start = time.time()
    deduped = merge_loader.deduplicate(duplicate_data)
    duration = time.time() - start
    
    # SLA: Must process 10M rows in < 5 minutes
    assert duration < 300, f"Deduplication took {duration}s, exceeds 5min SLA"
    
    # Verify memory usage doesn't explode
    assert deduped.rdd.getNumPartitions() < 1000, "Too many partitions"

def test_decryption_performance_baseline():
    """Establish baseline for decryption performance regression testing"""
    encrypted_df = create_encrypted_dataframe(rows=100_000)
    
    start = time.time()
    decrypted = transformer.transform(encrypted_df)
    decrypted.count()  # Force evaluation
    duration = time.time() - start
    
    # Document baseline: 100K rows in < 30 seconds
    assert duration < 30
    print(f"Decryption baseline: {duration:.2f}s for 100K rows")
```

---

## Code Quality Observations

### ✅ **Excellent: Real Cryptographic Testing**

**File:** `tests/unit/decryption_transformer_test.py`

**What's Good:**
```python
# Lines 75-127: Uses REAL crypto with known test vectors
TEST_KEY = "6E327234753778214125442A472D4B6150645367566B59703373367638792F42"

@pytest.mark.parametrize("test_case", [
    CTLPayloadTestCase(
        payload='aes256cbc#v0#{"iv":"t3httVboeXivrN9QJ1qKqQ==","ct":"8hVoYNkerQ1NKxb2pfv1YQ=="}',
        expected="Scrubbed",
        id="encrypted_scrubbed",
    ),
    ...
])
def test_decrypt_ctl_payload(test_case):
    """Test CTL payload decryption with various input types."""
    aes = AES256CBCDecryptStrategy(encryption_key=TEST_KEY, logger=logger)
    result = aes.decrypt_ctl_payload(encrypted_payload=test_case.payload)
    assert result == test_case.expected
```

**Why This is Excellent:**
- ✅ Uses real AES-256-CBC operations (not mocked)
- ✅ Known plaintext/ciphertext pairs from production system (Wakanda)
- ✅ Catches actual crypto bugs (padding, encoding, IV handling)
- ✅ Clear test case descriptions with `id` parameter
- ✅ Covers edge cases (empty, None, malformed JSON)

**Industry Best Practice:** This follows the "test what you ship" principle.

---

### ⚠️ **Concern: Over-Mocking in json_cloudfiles_reader_test.py**

**Problem:**  
Every single test mocks the entire Spark reader chain. This means:
- We never test real Spark behavior
- Integration bugs won't be caught
- Changes to Spark Auto Loader could break us silently

**Example:** All 7 tests have this pattern:
```python
with mock.patch("reader.readers.json_cloudfiles_reader.SparkSession") as mock_spark:
    mock_read_stream = mock.Mock()
    mock_format = mock.Mock()
    mock_option_chain = mock.Mock()
    # ... 15 lines of mock setup
```

**Better Approach:**  
Keep mocked tests for speed, but add **at least 2 integration tests** that use real Spark:
1. Test with valid JSON files
2. Test with malformed JSON to verify rescued data column actually works

---

### ✅ **Excellent: Comprehensive Config Validation**

**File:** `tests/unit/config_validator_test.py`

**What's Good:**
```python
# Lines 70-100: Tests both schema AND semantic validation
def test_validate_schema_missing_transformer_config(minimal_config, schema_path):
    """Cover several transformer-related schema failure and success scenarios."""
    
    # 1) Missing decryption config -> should error
    cfg = copy.deepcopy(minimal_config)
    cfg["layer_defaults"]["bronze"]["transformers"] = ["decryption"]
    errs = cv.validate_schema(schema_path, cfg)
    assert any("decryption" in e for e in errs)
    
    # 2) Missing type_cast config -> should error
    ...
```

**Why This is Good:**
- ✅ Tests fail-fast validation (catches errors before pipeline runs)
- ✅ Uses real JSON schema validation
- ✅ Covers multiple error scenarios in one test (efficient)
- ✅ Clear error message validation

---

### ⚠️ **Readability Issue: Excessive Mock Setup Boilerplate**

**Problem:**  
Many tests have 15+ lines of identical mock setup code, making the actual test logic hard to find.

**Example:** `json_cloudfiles_reader_test.py` - every test repeats this:
```python
with mock.patch("reader.readers.json_cloudfiles_reader.SparkSession") as mock_spark:
    mock_read_stream = mock.Mock()
    mock_format = mock.Mock()
    mock_option_chain = mock.Mock()
    mock_option_chain.option.return_value = mock_option_chain
    mock_option_chain.load.return_value = mock.Mock()
    mock_spark.builder.getOrCreate.return_value.readStream = mock_read_stream
    mock_read_stream.format.return_value = mock_format
    mock_format.option.return_value = mock_option_chain
    
    # ACTUAL TEST STARTS HERE (line 60)
    reader.read()
    ...
```

**Suggested Refactor:**
```python
@pytest.fixture
def mock_spark_reader_chain():
    """Fixture to reduce boilerplate in reader tests"""
    with mock.patch("reader.readers.json_cloudfiles_reader.SparkSession") as mock_spark:
        mock_option_chain = Mock()
        mock_option_chain.option.return_value = mock_option_chain
        mock_option_chain.load.return_value = Mock()
        mock_option_chain.schema.return_value = mock_option_chain
        
        mock_spark.builder.getOrCreate.return_value.readStream.format.return_value.option.return_value = mock_option_chain
        
        yield mock_option_chain

# Usage in tests:
def test_rescued_data_column_with_default_config(mock_spark_reader_chain):
    config = PipelineConfig(...)
    reader = JSONCloudFilesReader(config)
    reader.read()
    
    # Now the test logic is immediately visible
    rescued_calls = [
        call for call in mock_spark_reader_chain.option.call_args_list
        if call[0][0] == "cloudFiles.rescuedDataColumn"
    ]
    assert rescued_calls[0][0][1] == "_rescued_data"
```

---

### ✅ **Excellent: Edge Case Coverage**

**File:** `tests/unit/decryption_transformer_test.py`

**What's Good:**
```python
# Lines 99-112: Comprehensive edge case testing
CTLPayloadTestCase(payload="", expected="", id="empty_string"),
CTLPayloadTestCase(payload=None, expected="", id="none_value"),
CTLPayloadTestCase(
    payload='aes256cbc#v0#{"iv":"x","MISSING_CT":"y"}',
    expected="Exception: wrong json format, expected 'ct' & 'iv' keys",
    id="missing_ct_key",
),
CTLPayloadTestCase(
    payload="aes256cbc#v0#not-valid-json",
    expected="JSONDecodeError: wrong value format",
    id="invalid_json",
),
```

**Why This Matters:**
- ✅ Tests don't just verify happy path
- ✅ Null/empty handling prevents NullPointerExceptions in production
- ✅ Error messages are validated (not just that an error occurs)
- ✅ Graceful degradation instead of crash

---

## Suggested Improvements

### 🔧 **High Priority: Add CDC Flow Verification**

```python
# tests/unit/merge_loader_integration_test.py

def test_merge_loader_full_flow():
    """
    Integration test: Verify MergeLoader creates all components correctly
    
    This test should verify:
    1. Streaming table is registered
    2. View is created with correct name
    3. CDC flow is registered with correct parameters
    4. Quarantine table is created for Silver layer only
    """
    config = PipelineConfig(
        catalog="test_catalog",
        schema="test_schema", 
        table="test_table",
        primary_keys=["id"],
        sequence_by="updated_at",
        loader="merge",
        metadata={"layer": "silver"}
    )
    
    with patch.object(StreamingTableBuilder, 'register_streaming_table') as mock_streaming, \
         patch.object(StreamingTableBuilder, 'register_view') as mock_view, \
         patch.object(StreamingTableBuilder, 'register_cdc_flow') as mock_cdc, \
         patch.object(StreamingTableBuilder, 'quarantine_append_flow') as mock_quarantine:
        
        loader = MergeLoader(config)
        loader.build_and_register(reader=Mock(), transformer=None)
        
        # VERIFY ALL COMPONENTS CALLED IN ORDER
        assert mock_streaming.called, "Streaming table must be registered"
        assert mock_view.called, "View must be registered"
        assert mock_cdc.called, "CDC flow must be registered"
        
        # VERIFY CDC PARAMETERS
        cdc_call = mock_cdc.call_args
        assert cdc_call.kwargs['target'] == "test_catalog.test_schema.test_table"
        assert cdc_call.kwargs['primary_keys'] == ["id"]
        assert cdc_call.kwargs['sequence_by'] == "updated_at"
        
        # VERIFY QUARANTINE CREATED FOR SILVER
        assert mock_quarantine.called, "Silver layer must create quarantine table"
        quarantine_call = mock_quarantine.call_args
        assert quarantine_call.kwargs['condition'] == "error_details IS NOT NULL"

def test_merge_loader_bronze_no_quarantine():
    """Verify Bronze layer does NOT create quarantine table"""
    config = PipelineConfig(
        table="test",
        loader="merge",
        metadata={"layer": "bronze"}  # Bronze layer
    )
    
    with patch.object(StreamingTableBuilder, 'quarantine_append_flow') as mock_quarantine:
        loader = MergeLoader(config)
        loader.build_and_register(reader=Mock(), transformer=None)
        
        # Bronze should NOT call quarantine
        assert not mock_quarantine.called, "Bronze layer must NOT create quarantine"
```

---

### 🔧 **High Priority: Test Transformer Pipeline Composition**

```python
# tests/unit/transformer_pipeline_integration_test.py

def test_full_transformer_pipeline_bronze_to_silver():
    """
    Test complete transformer pipeline matching production config.
    
    Simulates: Bronze → Silver transformation with all transformers
    """
    from pyspark.sql.types import StructType, StructField, StringType, LongType
    
    # Create raw Bronze data (encrypted, wrong types, needs timestamp)
    bronze_schema = StructType([
        StructField("id", StringType()),  # Should be Long
        StructField("ssn", StringType()),  # Encrypted
        StructField("message", StringType()),
    ])
    
    bronze_data = [
        ("1", 'aes256cbc#v0#{"iv":"...", "ct":"..."}', "Hello"),
        ("2", 'aes256cbc#v0#{"iv":"...", "ct":"..."}', "World"),
    ]
    df = spark.createDataFrame(bronze_data, bronze_schema)
    
    # Configure full transformer pipeline
    config = PipelineConfig(
        table="test",
        transformers=["decryption", "type_cast", "load_timestamp"],
        decrypt_columns=["ssn"],
        type_cast={"id": "long"},
        # ... (full config)
    )
    
    # Apply pipeline
    pipeline = TransformerPipeline(config)
    result = pipeline.transform(df)
    
    # ASSERTIONS:
    # 1. Type casting worked
    assert result.schema["id"].dataType == LongType()
    
    # 2. Decryption worked (verify SSN is plaintext)
    ssn_value = result.select("ssn").first()[0]
    assert not ssn_value.startswith("aes256cbc#v0#")
    
    # 3. Load timestamp added
    assert "load_timestamp" in result.columns
    assert result.filter("load_timestamp IS NULL").count() == 0
    
    # 4. No columns dropped
    assert set(df.columns).issubset(set(result.columns))
```

---

### 🔧 **Medium Priority: Add Streaming Behavior Tests**

```python
# tests/unit/streaming_behavior_test.py

def test_streaming_checkpoint_recovery():
    """
    Verify pipeline can recover from checkpoint after failure.
    
    This is critical for production streaming pipelines.
    """
    with tempfile.TemporaryDirectory() as checkpoint_dir:
        # Write initial batch of data
        write_json_files(path="/tmp/stream_test", batch=1)
        
        config = PipelineConfig(
            source_path="/tmp/stream_test",
            reader_type="json",
            checkpoint_location=checkpoint_dir
        )
        
        reader = JSONCloudFilesReader(config)
        df = reader.read()
        
        # Process first batch
        query = df.writeStream.format("memory") \
            .option("checkpointLocation", checkpoint_dir) \
            .start()
        query.processAllAvailable()
        query.stop()
        
        # Write second batch while stopped
        write_json_files(path="/tmp/stream_test", batch=2)
        
        # Restart from checkpoint
        df2 = reader.read()
        query2 = df2.writeStream.format("memory") \
            .option("checkpointLocation", checkpoint_dir) \
            .start()
        query2.processAllAvailable()
        
        # VERIFY: Second batch was processed (not re-processed first batch)
        result = spark.sql("SELECT * FROM memory")
        assert result.count() == BATCH1_COUNT + BATCH2_COUNT
        query2.stop()
```

---

### 🔧 **Low Priority: Add Negative Config Tests**

```python
# tests/unit/config_validator_test.py (additions)

def test_conflicting_loader_and_primary_keys():
    """Verify validation catches append loader with primary_keys set"""
    config = {
        "tables": [{
            "table": "test",
            "loader": "append",
            "primary_keys": ["id"]  # INVALID: append doesn't use primary_keys
        }]
    }
    
    errors = cv.validate_semantics(config)
    assert any("append loader" in e and "primary_keys" in e for e in errors)

def test_merge_loader_without_sequence_by():
    """Verify merge loader requires sequence_by for deduplication"""
    config = {
        "tables": [{
            "table": "test",
            "loader": "merge",
            "primary_keys": ["id"],
            # Missing sequence_by!
        }]
    }
    
    errors = cv.validate_semantics(config)
    assert any("sequence_by" in e for e in errors)

def test_transformer_column_references_nonexistent_field():
    """Verify transformer config references valid columns"""
    config = {
        "tables": [{
            "table": "test",
            "transformers": ["type_cast"],
            "type_cast": {
                "nonexistent_column": "long"  # Column doesn't exist in schema
            }
        }]
    }
    
    # This might require schema awareness - may not be feasible in static validation
    # But documenting the gap
```

---

## Final Recommendations

### ✅ **Must Fix Before Merge (Blockers)**

1. **Add CDC Flow Integration Test** - Verify `register_cdc_flow()` is called with correct parameters
2. **Add Rescued Data Integration Test** - Verify malformed JSON actually goes to `_rescued_data` column
3. **Strengthen Mock Assertions** - Verify order and finality of option calls, not just presence

### ⚠️ **Should Fix Soon (Tech Debt)**

4. **Add Transformer Pipeline Tests** - Test chaining multiple transformers
5. **Add Performance Baselines** - Document expected performance for regression detection
6. **Reduce Mock Boilerplate** - Extract common mock setups to fixtures

### 💡 **Nice to Have (Future Improvements)**

7. **Add Streaming Recovery Tests** - Verify checkpoint recovery works
8. **Add Negative Config Tests** - Test invalid configurations fail gracefully
9. **Add Multi-Environment Tests** - Test config works across dev/stage/prod

---

## Conclusion

**Overall Assessment:** The test suite is **above average** for a data pipeline project but has **critical gaps in CDC and streaming verification** that must be addressed for production confidence.

**What's Working Well:**
- ✅ Real cryptographic testing (not mocked)
- ✅ Comprehensive edge case coverage
- ✅ Strong config validation
- ✅ Appropriate use of real Spark operations

**What Needs Immediate Attention:**
- ❌ CDC deduplication is simulated, not tested
- ❌ Rescued data column behavior is mocked, not verified
- ❌ No end-to-end pipeline tests
- ❌ No performance validation

**Risk Level:** **MEDIUM-HIGH** - Core data integrity features (CDC, rescued data) are not fully validated.

**Recommended Action:** Implement the 3 "Must Fix" improvements before merging to production. The current tests provide good unit coverage but insufficient integration coverage for critical data pipeline operations.
