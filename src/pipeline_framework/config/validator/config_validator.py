# import json
# import logging
# import os
# import sys
# from typing import Any

# import yaml
# from jsonschema import Draft202012Validator

# # Define a standard output file for errors
# ERROR_LOG_FILE = "config_validation_errors.log"
# # logging.basicConfig(
# #     level=logging.INFO,  # Set higher level for general logs
# #     format="%(levelname)s: %(message)s",
# #     handlers=[
# #         # Handler for errors/critical messages
# #         logging.StreamHandler(sys.stderr)
# #     ],
# # )
# logger = logging.getLogger(__name__)
# logger.setLevel(logging.INFO)


# def load_yaml_file(path: str) -> dict[str, Any]:
#     """Load a YAML file into a Python dict."""
#     with open(path, encoding="utf-8") as f:
#         return yaml.safe_load(f) or {}


# def load_yaml_str(yaml_str: str) -> dict[str, Any]:
#     """Load YAML text into a Python dict."""
#     return yaml.safe_load(yaml_str) or {}


# def load_schema(path: str) -> dict[str, Any]:
#     """Load a JSON schema file into a Python dict."""
#     with open(path, encoding="utf-8") as f:
#         return json.load(f)


# def validate_schema(schema_path: str, config: dict[str, Any]) -> list[str]:
#     """
#     Validate a configuration dict against the JSON Schema at schema_path.
#     Returns a list of human-readable error messages (empty => valid).
#     """
#     schema = load_schema(schema_path)
#     validator = Draft202012Validator(schema)

#     errors: list[str] = []
#     # Sort errors by path for stable, readable output
#     for error in sorted(validator.iter_errors(config), key=lambda e: list(e.path)):
#         loc = "/".join([str(p) for p in error.path]) or "<root>"
#         errors.append(f"Schema error at '{loc}': {error.message}")
#     return errors


# def semantic_checks(config: dict[str, Any]) -> tuple[list[str], list[str]]:
#     """
#     Organization-specific semantic validation (non-JSON-Schema checks).
#     Returns (errors, warnings).
#     """
#     errors: list[str] = []
#     warnings: list[str] = []

#     tables = config.get("tables", [])
#     names = [t.get("table") for t in tables if isinstance(t, dict)]
#     dupes = {n for n in names if names.count(n) > 1}
#     if dupes:
#         errors.append(f"Duplicate table names detected: {sorted(dupes)}")

#     defaults = config.get("layer_defaults", {})

#     bronze_identity_def = (defaults.get("bronze", {}) or {}).get("identity")
#     silver_identity_def = (defaults.get("silver", {}) or {}).get("identity")

#     for t in tables:
#         ident = t.get("identity")
#         if ident is None and (not bronze_identity_def or not silver_identity_def):
#             warnings.append(
#                 f"Table '{t.get('table')}' relies on defaults for identity, "
#                 f"but one of the layer defaults is missing 'identity'."
#             )

#     return errors, warnings


# # ----------------------------
# # Entry point
# # ----------------------------


# def validate_config(config_yaml_path: str, json_schema_path: str) -> None:
#     """
#     Entry point for config validation in a CLI/pre-commit context.
#     - Loads, validates, and runs semantic checks.
#     - Writes all errors and warnings to ERROR_LOG_FILE.
#     - Exits with code 0 on PASS/WARN, or 1 on FAIL.
#     """
#     all_messages: list[str] = []
#     has_errors = False
#     has_warnings = False

#     # Load YAML -> dict
#     try:
#         config_obj = load_yaml_file(config_yaml_path)
#     except Exception as e:
#         all_messages.append(f"FATAL: Could not load YAML file {config_yaml_path}: {e}")
#         # Proceed to error handling and exit below
#     else:
#         # Schema validation (optional)
#         schema_errors: list[str] = []
#         if json_schema_path:
#             schema_errors = validate_schema(json_schema_path, config_obj)

#         # Semantic checks
#         semantic_errors, warnings = semantic_checks(config_obj)

#         # Consolidate Messages and Determine Status

#         # Schema Errors (FAIL)
#         if schema_errors:
#             all_messages.append("\n--- SCHEMA VALIDATION ERRORS (FAIL) ---")
#             all_messages.extend(schema_errors)
#             has_errors = True

#         # Semantic Errors (FAIL)
#         if semantic_errors:
#             all_messages.append("\n--- SEMANTIC CHECK ERRORS (FAIL) ---")
#             all_messages.extend(semantic_errors)
#             has_errors = True

#         # Warnings (WARN)
#         if warnings:
#             all_messages.append("\n--- SEMANTIC CHECK WARNINGS (WARN) ---")
#             all_messages.extend(warnings)
#             has_warnings = True

#     # --- FINAL REPORTING AND EXIT ---

#     output_content = [f"Validation Report for: {config_yaml_path}", "-" * 40]
#     output_content.extend(all_messages)
#     output_content.append("-" * 40)

#     # Write all consolidated output to the log file
#     with open(ERROR_LOG_FILE, "w") as f:
#         f.write("\n".join(output_content))

#     if has_errors:
#         logger.error(f"Validation FAILED. Details written to {ERROR_LOG_FILE}")
#         # Exit with a non-zero code to block the commit/process
#         sys.exit(1)

#     elif has_warnings:
#         logger.warning(
#             f"Validation passed with WARNINGS. Details written to {ERROR_LOG_FILE}"
#         )
#         # Exit with 0, but provide the warning message
#         sys.exit(0)

#     else:
#         logger.info("Validation PASSED.")
#         # Clean up the old log file if successful to avoid confusion
#         if os.path.exists(ERROR_LOG_FILE):
#             os.remove(ERROR_LOG_FILE)

#         # Exit with zero code for success
#         sys.exit(0)


# if __name__ == "__main__":
#     if len(sys.argv) < 2:
#         logger.error(f"Usage: python config_validator.py <config_yaml_path> {sys.argv}")
#         sys.exit(1)

#     file_paths = sys.argv[1:]

#     config_path = sys.argv[1]
#     schema_path = "src/pipeline_framework/config/config_expected_schema.json"

#     validate_config(config_path, schema_path)


import json
import logging
import os
import sys
from typing import Any

import yaml
from jsonschema import Draft202012Validator

# Define a standard output file for errors
ERROR_LOG_FILE = "config_validation_errors.log"
logger = logging.getLogger(__name__)
# Set to INFO level globally
logger.setLevel(logging.INFO)


def load_yaml_file(path: str) -> dict[str, Any]:
    """Load a YAML file into a Python dict."""
    with open(path, encoding="utf-8") as f:
        return yaml.safe_load(f) or {}


def load_schema(path: str) -> dict[str, Any]:
    """Load a JSON schema file into a Python dict."""
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def validate_schema(schema_path: str, config: dict[str, Any]) -> list[str]:
    """
    Validate a configuration dict against the JSON Schema at schema_path.
    Returns a list of human-readable error messages (empty => valid).
    """
    schema = load_schema(schema_path)
    validator = Draft202012Validator(schema)

    errors: list[str] = []
    # Sort errors by path for stable, readable output
    for error in sorted(validator.iter_errors(config), key=lambda e: list(e.path)):
        loc = "/".join([str(p) for p in error.path]) or "<root>"
        errors.append(f"Schema error at '{loc}': {error.message}")
    return errors


def semantic_checks(config: dict[str, Any]) -> tuple[list[str], list[str]]:
    """
    Organization-specific semantic validation (non-JSON-Schema checks).
    Returns (errors, warnings).
    """
    errors: list[str] = []
    warnings: list[str] = []

    tables = config.get("tables", [])
    names = [t.get("table") for t in tables if isinstance(t, dict)]
    dupes = {n for n in names if names.count(n) > 1}
    if dupes:
        errors.append(f"Duplicate table names detected: {sorted(dupes)}")

    defaults = config.get("layer_defaults", {})

    bronze_identity_def = (defaults.get("bronze", {}) or {}).get("identity")
    silver_identity_def = (defaults.get("silver", {}) or {}).get("identity")

    for t in tables:
        ident = t.get("identity")
        if ident is None and (not bronze_identity_def or not silver_identity_def):
            warnings.append(
                f"Table '{t.get('table')}' relies on defaults for identity, "
                f"but one of the layer defaults is missing 'identity'."
            )

    return errors, warnings


def validate_single_config(
    config_yaml_path: str, json_schema_path: str
) -> tuple[bool, list[str]]:
    """
    Validates a single config file.
    Returns: (has_errors, all_messages)
    """
    all_messages: list[str] = []
    has_errors = False
    has_warnings = False  # Track warnings but don't fail the return status

    # Load YAML -> dict
    try:
        config_obj = load_yaml_file(config_yaml_path)
    except Exception as e:
        all_messages.append(f"FATAL: Could not load YAML file {config_yaml_path}: {e}")
        return (True, all_messages)  # Immediate failure on load error

    # Schema validation (optional)
    schema_errors: list[str] = []
    if json_schema_path:
        try:
            schema_errors = validate_schema(json_schema_path, config_obj)
        except Exception as e:
            all_messages.append(f"FATAL: Could not load or run schema validation: {e}")
            return (True, all_messages)

    # Semantic checks
    semantic_errors, warnings = semantic_checks(config_obj)

    # Consolidate Messages and Determine Status

    # Schema Errors (FAIL)
    if schema_errors:
        all_messages.append("\n--- SCHEMA VALIDATION ERRORS (FAIL) ---")
        all_messages.extend(schema_errors)
        has_errors = True

    # Semantic Errors (FAIL)
    if semantic_errors:
        all_messages.append("\n--- SEMANTIC CHECK ERRORS (FAIL) ---")
        all_messages.extend(semantic_errors)
        has_errors = True

    # Warnings (WARN)
    if warnings:
        all_messages.append("\n--- SEMANTIC CHECK WARNINGS (WARN) ---")
        all_messages.extend(warnings)
        has_warnings = True

    # Add success message if no errors/warnings
    if not has_errors and not has_warnings:
        all_messages.append("Validation PASSED (No errors or warnings).")

    return (has_errors, has_warnings, all_messages)


def main_validation_run() -> None:
    """
    Handles CLI arguments, runs validation for all files, and controls the final exit status.
    """
    if len(sys.argv) < 2:
        # Output to stderr so pre-commit/shell displays the usage error
        logger.error(
            "ERROR: Usage: python config_validator.py <config_yaml_path1> [path2...]"
        )
        sys.exit(1)

    file_paths = sys.argv[1:]

    # Schema is assumed to be fixed for all files
    schema_path = "src/pipeline_framework/config/validator/config_expected_schema.json"

    # Master list to collect all results, and master status flags
    master_log_content: list[str] = [
        f"--- Master Validation Report ({len(file_paths)} files) ---"
    ]
    master_has_errors = False
    master_has_warnings = False

    for i, path in enumerate(file_paths):
        # 1. Run validation for the single file
        has_errors, has_warnings, messages = validate_single_config(path, schema_path)

        # 2. Consolidate results
        master_log_content.append(f"\n[{i + 1}/{len(file_paths)}] File: {path}")
        master_log_content.extend(messages)

        # 3. Update master status
        if has_errors:
            master_has_errors = True
        elif has_warnings:
            master_has_warnings = True

    # --- FINAL REPORTING AND EXIT ---

    # Write all consolidated output to the log file
    final_log_path = ERROR_LOG_FILE
    with open(final_log_path, "w") as f:
        f.write("\n".join(master_log_content))

    # Clean up the log file if everything passed cleanly
    if (
        not master_has_errors
        and not master_has_warnings
        and os.path.exists(final_log_path)
    ):
        os.remove(final_log_path)

    # Final Exit Status Control
    if master_has_errors:
        logger.error(
            f"\nValidation FAILED for one or more files. Details written to {final_log_path}",
        )
        sys.exit(1)

    elif master_has_warnings:
        logger.warning(
            f"Validation PASSED with WARNINGS. Details written to {final_log_path}"
        )
        sys.exit(0)

    else:
        logger.info("All files passed validation successfully.")
        sys.exit(0)


if __name__ == "__main__":
    # Call the new multi-file runner function
    main_validation_run()
