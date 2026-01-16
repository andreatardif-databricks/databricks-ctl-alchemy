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
  - Unknown transformer names (controlled by `$defs/transformer_enum`)
  - Missing transformer config when a transformer is declared (conditional `if`/`then` rules)
  - Transformer-specific shape errors (e.g., `decryption.columns` must be a non-empty array; `vrd_filter` must be an array of objects)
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

The schema contains the following major validations:

- **Top-level shape**
  - Root must be an object and must include `layer_defaults` and `tables`.
  - `additionalProperties: false` prevents unknown top-level keys.

- **Layer defaults (`layer_defaults`)**
  - Must contain both `bronze` and `silver` objects.
  - `bronze` and `silver` have their own `required` fields (e.g., `reader`, `loader`, `source_prefix`/`source_catalog`, `identity`, `transformers`).
  - Each layer can declare a `transformers` array (enum-restricted) and may include transformer config properties (`type_cast`, `vrd_filter`, `decryption`).

- **Transformer enum**
  - The allowed transformer names are defined in `$defs/transformer_enum` (e.g. `"vrd_filter"`, `"type_cast"`, `"decryption"`, `"load_timestamp"`).

- **Transformer-specific configs** (examples)
  - `vrd_filter` is an array of objects (minItems: 1). Each object must have at least one property and property values must be strings (implementation detail: restrict values to strings where applicable).
  - `decryption` require `columns` arrays with `minItems: 1` and no additional properties.
  - `type_cast` is an object (open-ended in current schema).

- **Conditional requirements (important)**
  - If a transformer name appears in the `transformers` (or `transformers_extend`) array, the schema uses `if`/`then` to require that the corresponding config object (e.g., `decryption`) is present at the same level.

- **Tables section**
  - `tables` is an array of objects; each object must have `table` (string), and optionally `identity`, `sequence_by`, `bronze`/`silver` overrides.
  - Table-level `transformers_extend` can list transformers — the same conditional requirement applies: if present the corresponding transformer config must also be present at the table level.

---

## Semantic Checks (in Python)

Some checks are implemented in `config_validator.py` because they are easier or clearer to implement in Python:

- **Duplicate table names** → fails validation (error).
- **Missing identity defaults** → warns if a table omits `identity` and a layer default identity is missing.

These checks run after schema validation and their messages are included in the final report.

---

## How to add a new transformer (step-by-step)

If you add a new transformer in code (e.g., implement `my_transformer`), update the schema so configs referencing it are validated and required as appropriate.

1. **Add transformer name to enum**
   - Edit `$defs/transformer_enum` and add the string name:

```json
"transformer_enum": {
  "type": "string",
  "enum": [
    "vrd_filter",
    "type_cast",
    "decryption",
    "load_timestamp",
    "my_transformer"  
  ]
}
```

2. **Add transformer config definition**
   - Under `$defs`, add a new `$defs/my_transformer_config` describing its expected structure and constraints (types, required props, additionalProperties, etc.). Example:

```json
"my_transformer_config": {
  "type": "object",
  "properties": {
    "param": { "type": "string" },
    "columns": { "type": "array", "items": { "type": "string" }, "minItems": 1 }
  },
  "required": ["param"],
  "additionalProperties": false
}
```

3. **Reference the config in layer/table properties**
   - In each place where transformer configs are allowed (e.g., `layer_defaults.bronze.properties` and `layer_defaults.silver.properties` and the table-level `bronze`/`silver`), add:

```json
"my_transformer": { "$ref": "#/$defs/my_transformer_config" }
```

4. **Add conditional `if`/`then` rule**
   - Update `$defs/layer_transformation_logic` and `$defs/table_transformation_logic` to require the presence of `my_transformer` when `transformers` (or `transformers_extend`) contains `"my_transformer"`. Follow existing pattern:

```json
{
  "if": {
    "properties": { "transformers": { "contains": { "const": "my_transformer" } } },
    "required": ["transformers"]
  },
  "then": { "required": ["my_transformer"] }
}
```

5. **Add / update tests**
   - Add unit tests covering schema failure when transformer is listed but config missing, invalid config shapes, and success when valid config is present (see `tests/unit/test_config_validator.py` for existing examples).

---

## Error messages & debugging

- Schema errors are collected and converted into human-readable strings by `validate_schema()` (see `config_validator.py`). Expect messages like `Schema error at '...': <detail>`.
- When adding new conditions or properties, run schema validation on example YAML files and unit tests to confirm failures/successes show the expected messages.

---

## Example: add `my_transformer` (summary)

1) Update enum → 2) Add `$defs/my_transformer_config` → 3) Add property refs under `bronze/silver` and table-level objects → 4) Add `if`/`then` condition in `layer_transformation_logic` & `table_transformation_logic` → 5) Add tests → 6) Run tests.

---

## Notes

If you add a transformer that requires a complex config shape, prefer to keep the schema explicit (set `additionalProperties: false` and list required props). This makes future troubleshooting and validation much easier.
