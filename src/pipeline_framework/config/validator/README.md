# Config Validator — Overview and Contribution Guide 

This document explains the high-level architecture and execution flow of the config validator, what validations are performed by the JSON Schema, and the steps required to add or update transformer configuration support in the JSON Schema.

---

## Purpose

The validator ensures unified table configuration YAML files conform to the expected shape and organization-specific rules. It runs two types of checks:

- **Schema validation** using JSON Schema to verify structure, types, and conditional constraints.
- **Semantic checks** in Python for organization-specific rules not convenient to express in JSON Schema (e.g., duplicate table names, warnings about missing defaults).

---

## Scope of validations

The validator detects two classes of issues:

- **Schema validation errors** (via JSON Schema)
  - Invalid top-level shape (missing `layer_defaults` or `tables`, unexpected top-level keys)
  - Missing/incorrect types for required fields (`reader`, `loader`, `identity`, etc.)
  - Transformer objects with invalid `type` or missing `params` (transformers are now object-form)
  - Transformer `params` shape errors (e.g., `decryption.params.columns` must be a non-empty array; `vrd_filter.params` must be a non-empty array of objects)
  - Table-level shape errors (missing `table`, invalid `bronze`/`silver` overrides)

- **Semantic checks** (implemented in `config_validator.py`)
  - Duplicate table names → **error**
  - Missing identity defaults at both table and layer level → **warning**

These checks produce human-readable messages and are aggregated into `config_validation_errors.log`. Schema errors cause validation to fail; semantic checks surface warnings or errors as implemented.

---

## Execution Flow (High-level)

1. `config_validator.main_validation_run()` accepts one or more config file paths (CLI).
2. For each file it calls `validate_single_config(path, schema_path)` which:
   - Loads YAML into a Python dict.
   - Runs `validate_schema(schema_path, config_dict)` (jsonschema Draft202012Validator).
   - Runs `semantic_checks(config_dict)` (duplicate detection, identity-default warnings).
   - Returns pass/fail flags and human-readable messages for reporting.
3. `main_validation_run()` aggregates results for all files and writes a consolidated log file (`config_validation_errors.log`) and returns a process exit status (0 for pass/warn, 1 for failure).

Files of interest:
- `src/pipeline_framework/config/validator/config_expected_schema.json` (the JSON Schema)
- `src/pipeline_framework/config/validator/config_validator.py` (validator logic)

---

## Pre-commit Integration (when validation runs automatically) 

This repository is configured to run the config validator as a `pre-commit` hook for changes to pipeline table configuration files. The hook is defined in the project's `.pre-commit-config.yaml` as a local hook named **`validate-custom-yaml`** and will run automatically when relevant files are staged.

Key points:
- Hook entry: `bash src/pipeline_framework/config/validator/run_validator.sh` (invokes the validator)
- Files matched: `src/pipeline_framework/pipelines/[^/]+/tables\.yml$` (only pipeline `tables.yml` files)
- Behavior: On failure the validator exits with a non-zero code and writes a consolidated report to `config_validation_errors.log`, causing the pre-commit hook to fail and block the commit/push.

---

## Validations done by the JSON Schema

The schema contains the following major validations (highlights):

- **Top-level shape**
  - Root must be an object and must include `layer_defaults` and `tables`.
  - `additionalProperties: false` prevents unknown top-level keys.
  - **Optional**: A top-level `privateai` object may be provided to hold global Private AI configuration (e.g., `privateai_url`, `privateai_config`, `privateai_batch_size`, etc.). When present, `build_table_config` will merge `privateai` into a table's `batch_privateai_scrubber` params for the `silver` layer where applicable.

- **Transformer objects (NEW)**
  - Transformers are represented as objects: `{ "type": "<name>", "params": <object|array> }`.
  - `layer_defaults.*.transformers` and `tables.*.*.transformers_extend` now accept *only* transformer objects (not plain strings).
  - The schema defines `$defs/transformer_obj` which requires a `type` and (for many transformer types) requires a `params` value validated per-type.
  - For transformer types that accept an array of items (e.g., `vrd_filter`, `type_cast`) the schema enforces `minItems: 1` for the array form. `params` can be an object or an array depending on transformer type.

- **Transformer-type-specific validation**
  - The schema uses conditional `if`/`then` rules inside `$defs/transformer_obj` so that when `type` == `decryption`, `params` must match `$defs/decryption_config` (which requires `columns` with `minItems: 1`), when `type` == `vrd_filter`, `params` must match `$defs/vrd_filter_config`, and so on.
  - This means *transformer-specific configuration must live inside `params`* of the transformer object — not as top-level per-transformer keys anymore.

- **Tables section**
  - `tables` is an array of objects; each object must have `table` (string), and optionally `identity`, `sequence_by`, `bronze`/`silver` overrides.
  - Table-level `transformers_extend` is an array of transformer objects; when a transformer object is present, its `params` are validated according to the transformer `type`.

---

## Semantic Checks (in Python)

Some checks are implemented in `config_validator.py` because they are easier or clearer to implement in Python:

- **Duplicate table names** → fails validation (error).
- **Missing identity defaults** → warns if a table omits `identity` and a layer default identity is missing.

These checks run after schema validation and their messages are included in the final report.

---

## How to add a new transformer (step-by-step)

When adding a new transformer implementation, follow this updated pattern which validates and enforces object-form transformers:

1. **Add transformer name to enum**
   - Edit `$defs/transformer_enum` and add the string name (e.g., `"my_transformer"`).

2. **Add transformer params definition**
   - Under `$defs`, add a new `$defs/my_transformer_config` describing the expected structure of `params` (types, required props, `additionalProperties` flag).
   - If `params` is conceptually an array, enforce `minItems: 1` to avoid empty arrays.

3. **Add conditional validation inside `transformer_obj`**
   - Update the `$defs/transformer_obj` `allOf` array with a conditional that matches the `type` and requires `params` to match your `$defs/my_transformer_config`. Example:

```json
{
  "if": { "properties": { "type": { "const": "my_transformer" } }, "required": ["type"] },
  "then": { "required": ["params"], "properties": { "params": { "$ref": "#/$defs/my_transformer_config" } } }
}
```

4. **Update tests**
   - Add unit tests covering cases where the transformer object is listed but `params` missing, invalid `params`, and valid `params` success cases. Update existing tests to use object-form transformer declarations.

5. **Code integration**
   - Ensure your transformer factory/constructors accept the `transformer_config` structure (the validator now expects `params` under each transformer object). For some transformers (e.g., batch PrivateAI scrubber) we also added logic to merge global `privateai` config into `params` during `build_table_config` when a `type == batch_privateai_scrubber` is present.

---

## Error messages & debugging

- Schema errors are collected and converted into human-readable strings by `validate_schema()` (see `config_validator.py`). Expect messages like `Schema error at '...': <detail>`.
- When adding new conditions or properties, run schema validation on example YAML files and unit tests to confirm failures/successes show the expected messages.

---

## Example: add `my_transformer` (summary)

1) Update enum → 2) Add `$defs/my_transformer_config` → 3) Add property refs under `bronze/silver` and table-level objects → 4) Add `if`/`then` condition in `layer_transformation_logic` & `table_transformation_logic` → 5) Add tests → 6) Run tests.

---

## Notes

- **Migration**: Existing configs that use string-only transformer declarations (e.g., `transformers: ["decryption"]`) should be migrated to object form:

```yaml
transformers:
  - type: "decryption"
    params:
      columns: ["col1", "col2"]
```

- **Backward compatibility**: Some code paths still tolerate legacy string entries for compatibility, but the schema and validator enforce object-form transformers in defaults and extends.

- **Testing & diagnostics**: Unit tests were updated to use object-form transformers and to assert that schema errors for missing transformer `params` mention `"params"` in their messages for clearer guidance.

- If you add a transformer that requires a complex config shape, prefer to keep the schema explicit (set `additionalProperties: false` and list required props). This makes future troubleshooting and validation much easier.
