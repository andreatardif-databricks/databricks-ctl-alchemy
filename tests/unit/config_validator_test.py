"""
Unit tests for ConfigValidator.
"""

import pytest
import tempfile
import os
import sys
from unittest.mock import patch
from hermes.pipeline_framework.config.config_validator import (
    validate_schema,
    semantic_checks,
    check_redaction_condition,
    validate_single_config,
    main
)


class TestConfigValidator:
    """Test suite for ConfigValidator module."""
    
    def test_validate_single_config_returns_3_tuple_on_yaml_load_failure(self):
        """
        Type: Regression
        Document known return type inconsistency (3-tuple on fatal error).
        """
        result = validate_single_config("/nonexistent/path.yml", "")
        
        assert len(result) == 3
        has_errors, has_warnings, messages = result
        assert has_errors is True
        assert has_warnings is True
        assert any("FATAL" in m for m in messages)
    
    def test_validate_single_config_valid_config_passes_cleanly(self):
        """Type: Unit - Verify valid config passes with no errors."""
        yaml_content = """
tables:
  - table: users
    identity: [id]
"""
        
        with tempfile.NamedTemporaryFile("w", suffix=".yml", delete=False) as f:
            f.write(yaml_content)
            path = f.name
        
        has_errors, has_warnings, messages = validate_single_config(path, "")
        
        assert has_errors is False
        assert has_warnings is False
        assert any("PASSED" in m for m in messages)
    
    def test_semantic_checks_duplicate_table_names(self):
        """Type: Unit - Verify duplicate table name detection."""
        config = {
            "tables": [
                {"table": "users"},
                {"table": "users"}
            ]
        }
        
        errors, _ = semantic_checks(config)
        
        assert len(errors) > 0
        assert any("Duplicate" in e for e in errors)
        assert any("users" in e for e in errors)
    
    def test_semantic_checks_three_tables_two_share_name(self):
        """Type: Unit - Verify specific duplicate is identified."""
        config = {
            "tables": [
                {"table": "users"},
                {"table": "callers"},
                {"table": "users"}
            ]
        }
        
        errors, _ = semantic_checks(config)
        
        assert len(errors) == 1
        assert "users" in errors[0]
        assert "callers" not in errors[0]
    
    def test_semantic_checks_both_layer_defaults_have_identity_no_warning(self):
        """Type: Unit - Verify no warnings when identity present in defaults."""
        config = {
            "tables": [{"table": "users"}],
            "layer_defaults": {
                "bronze": {"identity": ["id"]},
                "silver": {"identity": ["id"]}
            }
        }
        
        _, warnings = semantic_checks(config)
        
        assert len(warnings) == 0
    
    def test_semantic_checks_bronze_default_missing_identity_warns(self):
        """Type: Unit - Verify warning when bronze defaults missing identity."""
        config = {
            "tables": [{"table": "users"}],
            "layer_defaults": {
                "bronze": {},
                "silver": {"identity": ["id"]}
            }
        }
        
        _, warnings = semantic_checks(config)
        
        assert len(warnings) >= 1
        assert any("users" in w for w in warnings)
        assert any("bronze" in w for w in warnings)
    
    def test_check_redaction_condition_proper_trim_and_lower_no_warning(self):
        """Type: Unit - Verify proper condition structure passes."""
        redactions = [{
            "email": {
                "condition": "trim(lower(F.col('email'))) == trim(lower('US'))"
            }
        }]
        
        warnings = check_redaction_condition(redactions)
        
        assert len(warnings) == 0
    
    def test_check_redaction_condition_missing_trim_warns(self):
        """Type: Unit - Verify warning when trim() is missing."""
        redactions = [{
            "email": {
                "condition": "F.col('email').lower() == lower('US')"
            }
        }]
        
        warnings = check_redaction_condition(redactions)
        
        assert len(warnings) == 1
        assert "trim()" in warnings[0]
    
    def test_check_redaction_condition_mismatched_case_warns(self):
        """Type: Unit - Verify warning for case function mismatch."""
        redactions = [{
            "email": {
                "condition": "trim(lower(F.col('email'))) == trim(upper('US'))"
            }
        }]
        
        warnings = check_redaction_condition(redactions)
        
        assert len(warnings) == 1
        assert "mismatch" in warnings[0].lower()
    
    def test_check_redaction_condition_no_equality_operator_no_warning(self):
        """Type: Unit - Verify no warning when no equality comparison."""
        redactions = [{
            "email": {
                "condition": "F.col('email').isNotNull()"
            }
        }]
        
        warnings = check_redaction_condition(redactions)
        
        assert len(warnings) == 0
    
    def test_check_redaction_condition_non_dict_entry_gracefully_skipped(self):
        """Type: Edge - Verify non-dict entries don't cause errors."""
        redactions = [
            "not_a_dict",
            {"email": {"condition": None}}
        ]
        
        warnings = check_redaction_condition(redactions)
        
        assert len(warnings) == 0
    
    def test_validate_schema_valid_minimal_config_passes(self):
        """Type: Unit - Verify minimal valid config passes."""
        config = {
            "tables": [
                {"table": "users", "identity": ["id"]}
            ]
        }
        
        errors = validate_schema("", config)
        
        assert errors == []
    
    def test_validate_schema_missing_required_table_field(self):
        """Type: Negative - Verify error when 'table' field is missing."""
        config = {
            "tables": [
                {"identity": ["id"]}
            ]
        }
        
        errors = validate_schema("", config)
        
        assert len(errors) > 0
        assert any("table" in e.lower() for e in errors)
    
    def test_validate_schema_identity_not_a_list(self):
        """Type: Negative - Verify error when identity is not a list."""
        config = {
            "tables": [
                {"table": "users", "identity": "id"}
            ]
        }
        
        errors = validate_schema("", config)
        
        assert len(errors) > 0
        assert any("identity" in e.lower() for e in errors)
    
    def test_validate_schema_transformers_not_a_list(self):
        """Type: Negative - Verify error when transformers is not a list."""
        config = {
            "tables": [{"table": "users"}],
            "layer_defaults": {
                "bronze": {
                    "transformers": "load_timestamp"
                }
            }
        }
        
        errors = validate_schema("", config)
        
        assert len(errors) > 0
        assert any("transformers" in e.lower() for e in errors)
    
    def test_main_validation_run_no_args_exits_code_1(self):
        """Type: Integration - Verify exit code 1 when no arguments."""
        with patch.object(sys, "argv", ["config_validator.py"]):
            with pytest.raises(SystemExit) as exc_info:
                main()
        
        assert exc_info.value.code == 1
    
    def test_main_validation_run_valid_file_exits_code_0_no_log_file(self):
        """Type: Integration - Verify exit code 0 for valid config."""
        yaml_content = """
tables:
  - table: users
    identity: [id]
"""
        
        with tempfile.NamedTemporaryFile("w", suffix=".yml", delete=False) as f:
            f.write(yaml_content)
            path = f.name
        
        try:
            with patch.object(sys, "argv", ["config_validator.py", path]):
                with pytest.raises(SystemExit) as exc_info:
                    main()
            
            assert exc_info.value.code == 0
            assert not os.path.exists("config_validation_errors.log")
        finally:
            if os.path.exists("config_validation_errors.log"):
                os.remove("config_validation_errors.log")
    
    def test_main_validation_run_file_with_errors_exits_code_1_log_written(self):
        """Type: Integration - Verify exit code 1 and log file for errors."""
        yaml_content = """
tables:
  - table: users
  - table: users
"""
        
        with tempfile.NamedTemporaryFile("w", suffix=".yml", delete=False) as f:
            f.write(yaml_content)
            path = f.name
        
        try:
            with patch.object(sys, "argv", ["config_validator.py", path]):
                with pytest.raises(SystemExit) as exc_info:
                    main()
            
            assert exc_info.value.code == 1
            assert os.path.exists("config_validation_errors.log")
        finally:
            if os.path.exists("config_validation_errors.log"):
                os.remove("config_validation_errors.log")
    
    def test_main_validation_run_file_with_warnings_exits_code_0_log_written(self):
        """Type: Integration - Verify exit code 0 but log written for warnings."""
        yaml_content = """
tables:
  - table: users

layer_defaults:
  bronze: {}
  silver:
    identity: [id]
"""
        
        with tempfile.NamedTemporaryFile("w", suffix=".yml", delete=False) as f:
            f.write(yaml_content)
            path = f.name
        
        try:
            with patch.object(sys, "argv", ["config_validator.py", path]):
                with pytest.raises(SystemExit) as exc_info:
                    main()
            
            assert exc_info.value.code == 0
            assert os.path.exists("config_validation_errors.log")
            
            with open("config_validation_errors.log") as log_file:
                content = log_file.read()
                assert "WARN" in content
        finally:
            if os.path.exists("config_validation_errors.log"):
                os.remove("config_validation_errors.log")
