# Behavioral Gap Follow-Up Tickets

The QA testing plan identified four behavioral gaps in the Alchemy pipeline framework that require dedicated follow-up tickets. These gaps are covered by regression/documentation tests in the current test suite (to lock in current behavior) but are **not fixed** in this story.

---

## GAP-1: `validate_single_config` Return-Type Inconsistency

**File:** `src/pipeline_framework/config/config_validator.py`

**Description:**
The function signature implies a 2-tuple `(bool, list[str])` return type, but on a YAML load failure the function returns a 3-tuple `(bool, bool, list[str])`. Any caller that unpacks exactly two values will crash with:
```
ValueError: too many values to unpack
```

**Risk:** Silent production breakage if the config validator is ever called programmatically from a new path that uses 2-tuple unpacking.

**Action:** Normalize the return type to a consistent 3-tuple throughout, or update the docstring/signature to match the actual 3-tuple behavior.

**Locked-in by test:** `test_regression_validate_single_config_always_returns_3_tuple` in `tests/unit/config_loader_test.py`.

---

## GAP-2: `VRDTransformer` Has No `eval()` Error Handling

**File:** `src/pipeline_framework/transformer/transformers/vrd_transformer.py`

**Description:**
When a VRD filter expression is invalid (e.g., references `os`, `open`, or any name not in the `{F, df}` eval namespace), the `NameError` propagates unhandled, crashing the **entire pipeline micro-batch** and halting processing for all tables in the DLT pipeline.

By contrast, `FieldRedactionTransformer` wraps its eval call in a try/except block and appends the error to `error_details`, allowing the micro-batch to continue.

**Risk:** A single bad VRD config entry in `tables.yml` takes down the entire pipeline without a helpful error message surfaced to the operator.

**Action:** Wrap the `eval()` call in `VRDTransformer._transform()` in a try/except block. Either append to `error_details` (consistent with FieldRedactionTransformer) or fail with a clear `ValueError` at config-load time.

**Locked-in by tests:** `test_vrd_eval_os_raises_name_error_propagates`, `test_vrd_eval_open_raises_name_error_propagates` in `tests/unit/vrd_transformer_test.py` and `test_vrd_transformer_propagates_eval_error` in `tests/unit/eval_safety_comparison_test.py`.

---

## GAP-3: `TrimPhoneTransformer` Mask Mode Does Not Validate Digit-Only Input

**File:** `src/pipeline_framework/transformer/transformers/trim_phone_transformer.py`

**Description:**
The `mask` mode checks only the **character length** of the phone value (10–13 characters returns last 6 digits; outside that range returns `"NA"`). It does **not** check whether the value contains only digits.

As a result, a non-numeric string of length 10–13 (e.g., `"abcdefghijk"`) passes the length check and returns the last 6 characters (`"fghijk"`) instead of `"NA"`.

**Risk:** PII masking silently passes non-phone values through, potentially exposing sensitive data in a partially-masked form.

**Action:** Add a digit-only regex check (`re.match(r"^\d+$", value)`) before the length check in `mask` mode. Values that fail the digit check should return `"NA"`.

**Locked-in by test:** `test_trim_phone_mask_non_numeric_11_char_quirk` in `tests/unit/trim_phone_transformer_test.py`.

---

## GAP-4: `LoaderFactory` Is Case-Sensitive While `ReaderFactory` and `SpecFactory` Are Not

**File:** `src/pipeline_framework/loader/loader_factory.py`

**Description:**
`ReaderFactory.create_reader()` normalizes the reader type with `.lower()` before lookup, so `reader: JSON` works identically to `reader: json`. `SpecFactory.create_spec()` does the same.

`LoaderFactory.create_pipeline_loader()` performs a case-sensitive dict lookup (no `.lower()` call). This means `loader: MERGE` or `loader: Merge` raises `ValueError: Loader type 'MERGE' not found`, even though `loader: merge` works.

**Risk:** YAML configs that use uppercase loader types (common when copy-pasting from documentation) will fail silently by default during pipeline startup.

**Action:** Add `.lower()` normalization to `create_pipeline_loader()` before the dict lookup, matching the behavior of `ReaderFactory`.

**Locked-in by test:** `test_uppercase_variants_raise_value_error` in `tests/unit/loader_factory_test.py` (documents current behavior; update this test when the gap is fixed).
