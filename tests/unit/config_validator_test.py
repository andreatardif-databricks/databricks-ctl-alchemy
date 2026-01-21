# ruff: noqa: S101, E402
"""
Unit tests for config_validator.py
"""

import copy
import os
import sys
from pathlib import Path

import pytest
import yaml

# Add src to sys.path globally for all tests
project_root = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
src_path = os.path.join(project_root, "src")
sys.path.insert(0, src_path)

from pipeline_framework.config.validator import config_validator as cv

SCHEMA_PATH = "src/pipeline_framework/config/validator/config_expected_schema.json"


@pytest.fixture
def minimal_config():
    """A fresh minimal valid config dict for each test."""
    return copy.deepcopy(
        {
            "layer_defaults": {
                "bronze": {
                    "reader": "s3",
                    "loader": "append",
                    "source_prefix": "/bronze/path",
                    "identity": ["id"],
                    "transformers": [],
                },
                "silver": {
                    "reader": "kafka",
                    "loader": "merge",
                    "source_catalog": "catalog",
                    "source_schema": "schema",
                    "identity": ["id"],
                    "transformers": [],
                },
            },
            "tables": [{"table": "t1", "identity": ["id"], "sequence_by": None}],
        }
    )


@pytest.fixture
def schema_path():
    """Return the path to the JSON schema used for validation tests."""
    return SCHEMA_PATH


def write_yaml(tmp_path: Path, data: dict) -> Path:
    """Write `data` as YAML to a temporary file and return its filesystem Path."""
    p = tmp_path / "cfg.yml"
    p.write_text(yaml.safe_dump(data))
    return p


def test_validate_schema_valid_minimal(minimal_config, schema_path):
    """Schema validation succeeds for a minimal, correct configuration."""
    errs = cv.validate_schema(schema_path, minimal_config)
    assert errs == []


# def test_validate_schema_missing_transformer_config(minimal_config, schema_path):
#     """Cover several transformer-related schema failure and success scenarios.

#     Scenarios:
#     - A transformer is referenced but the corresponding config is missing -> error
#     - The `type_cast` transformer requires a present object but may be empty -> no error
#     - `vrd_filter` must be an array with at least one non-empty object -> errors for missing/empty
#     - `decryption` require a `columns` array with >=1 item
#     """
#     # 1) Missing decryption config -> should error mentioning 'decryption'
#     cfg = copy.deepcopy(minimal_config)
#     cfg["layer_defaults"]["bronze"]["transformers"] = [{"type": "decryption"}]

#     errs = cv.validate_schema(schema_path, cfg)
#     assert any("decryption" in e or "params" in e for e in errs), (
#         "Expected schema error requiring 'decryption' config"
#     )

#     # 2) Missing type_cast config -> should error mentioning 'type_cast'
#     cfg = copy.deepcopy(minimal_config)
#     cfg["layer_defaults"]["bronze"]["transformers"] = [{"type": "type_cast"}]

#     errs = cv.validate_schema(schema_path, cfg)
#     assert any("type_cast" in e or "params" in e for e in errs), (
#         "Expected schema error requiring 'type_cast' config when listed"
#     )

#     # 3) Present but empty type_cast config
#     cfg = copy.deepcopy(minimal_config)
#     cfg["layer_defaults"]["bronze"]["transformers"] = [
#         {"type": "type_cast", "params": []}
#     ]

#     errs = cv.validate_schema(schema_path, cfg)
#     assert any("type_cast" in e or "minItems" in e for e in errs), (
#         f"Expected type_cast minItems error, got: {errs}"
#     )

#     # 4) vrd_filter referenced but missing -> should error about 'vrd_filter'
#     cfg = copy.deepcopy(minimal_config)
#     cfg["layer_defaults"]["bronze"]["transformers"] = [{"type": "vrd_filter"}]

#     errs = cv.validate_schema(schema_path, cfg)
#     assert any("vrd_filter" in e or "params" in e for e in errs), (
#         "Expected schema error requiring 'vrd_filter' config"
#     )

#     # 5) vrd_filter present but empty list -> should fail minItems on vrd_filter
#     cfg = copy.deepcopy(minimal_config)
#     cfg["layer_defaults"]["bronze"]["transformers"] = [
#         {"type": "vrd_filter", "params": []}
#     ]

#     errs = cv.validate_schema(schema_path, cfg)
#     assert any("vrd_filter" in e or "minItems" in e for e in errs), (
#         f"Expected vrd_filter minItems error, got: {errs}"
#     )

#     # 6) vrd_filter present but contains empty object -> should fail minProperties
#     cfg = copy.deepcopy(minimal_config)
#     cfg["layer_defaults"]["bronze"]["transformers"] = [
#         {"type": "vrd_filter", "params": [{}]}
#     ]

#     errs = cv.validate_schema(schema_path, cfg)
#     assert any("minProperties" in e or "vrd_filter" in e for e in errs), (
#         f"Expected vrd_filter minProperties error, got: {errs}"
#     )

#     # 7) decryption referenced and present but missing 'columns' -> should error mentioning 'columns'
#     cfg = copy.deepcopy(minimal_config)
#     cfg["layer_defaults"]["bronze"]["transformers"] = [
#         {"type": "decryption", "params": {}}
#     ]

#     errs = cv.validate_schema(schema_path, cfg)
#     assert any("columns" in e for e in errs), (
#         "Expected error mentioning required 'columns' for decryption"
#     )

#     # 8) decryption present with empty columns array -> should error minItems
#     cfg = copy.deepcopy(minimal_config)
#     cfg["layer_defaults"]["bronze"]["transformers"] = [
#         {"type": "decryption", "params": {"columns": []}}
#     ]

#     errs = cv.validate_schema(schema_path, cfg)
#     assert any("minItems" in e or "columns" in e for e in errs), (
#         f"Expected decryption columns minItems error, got: {errs}"
#     )

#     # 9) invalid transformer name -> should produce an enum/schema error
#     cfg = copy.deepcopy(minimal_config)
#     cfg["layer_defaults"]["bronze"]["transformers"] = [{"type": "not_a_transformer"}]

#     errs = cv.validate_schema(schema_path, cfg)
#     # The validator should report the invalid value; assert we see the invalid token or an enum-related message
#     assert any("not_a_transformer" in e or "is not one of" in e for e in errs), (
#         f"Expected enum error for invalid transformer name, got: {errs}"
#     )


def test_semantic_checks_duplicate_tables_and_identity_warning(minimal_config):
    """Verify semantic_checks finds duplicate table names and identity-default warnings."""
    cfg = copy.deepcopy(minimal_config)
    # Duplicate table names
    cfg["tables"].append({"table": "t1", "sequence_by": None})

    errors, warnings = cv.semantic_checks(cfg)
    assert any("Duplicate table names" in e for e in errors)

    # Remove duplicate; now test missing defaults identity warning
    cfg = copy.deepcopy(minimal_config)
    # Remove identity from defaults to trigger warning when table doesn't set identity
    cfg["layer_defaults"]["bronze"].pop("identity")
    cfg["layer_defaults"]["silver"].pop("identity")

    # Make table omit identity
    cfg["tables"][0].pop("identity", None)

    errors, warnings = cv.semantic_checks(cfg)
    assert errors == []
    assert any("relies on defaults for identity" in w for w in warnings)


def test_validate_single_config_success_and_failure(
    tmp_path: Path, minimal_config, schema_path
):
    """Exercise validate_single_config for success, schema failure, and semantic failure cases."""
    # Valid config
    cfg = copy.deepcopy(minimal_config)
    p = write_yaml(tmp_path, cfg)

    has_errors, has_warnings, messages = cv.validate_single_config(str(p), schema_path)
    assert not has_errors
    assert not has_warnings
    assert any("Validation PASSED" in m for m in messages)

    # Schema failure: transformers reference without config
    cfg = copy.deepcopy(minimal_config)
    cfg["layer_defaults"]["bronze"]["transformers"] = [{"type": "decryption"}]
    p2 = write_yaml(tmp_path, cfg)

    has_errors, has_warnings, messages = cv.validate_single_config(str(p2), schema_path)
    assert has_errors
    assert any("SCHEMA VALIDATION ERRORS" in m for m in messages)

    # Semantic failure: duplicate table names
    cfg = copy.deepcopy(minimal_config)
    cfg["tables"].append({"table": "t1", "sequence_by": None})
    p3 = write_yaml(tmp_path, cfg)

    has_errors, has_warnings, messages = cv.validate_single_config(str(p3), schema_path)
    assert has_errors
    assert any("SEMANTIC CHECK ERRORS" in m for m in messages)
