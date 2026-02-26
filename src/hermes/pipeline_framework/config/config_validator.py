"""
ConfigValidator - Validates pipeline configuration files.
"""

import sys
from typing import Dict, Any, List, Tuple
import logging
from .config_loader import ConfigLoader

logger = logging.getLogger(__name__)


def validate_schema(schema_path: str, config: Dict[str, Any]) -> List[str]:
    """
    Validate configuration against schema.
    
    Args:
        schema_path: Path to JSON schema file (currently unused)
        config: Configuration dictionary to validate
        
    Returns:
        List of validation error messages
    """
    errors = []
    
    # Check tables is present and is a list
    if "tables" not in config:
        errors.append("Missing required field: 'tables'")
        return errors
    
    if not isinstance(config["tables"], list):
        errors.append("Field 'tables' must be a list")
        return errors
    
    # Validate each table
    for idx, table in enumerate(config["tables"]):
        if not isinstance(table, dict):
            errors.append(f"Table at index {idx} must be a dictionary")
            continue
        
        # Check required field: table
        if "table" not in table:
            errors.append(f"Table at index {idx} missing required field: 'table'")
        
        # Check identity is a list if present
        if "identity" in table and not isinstance(table["identity"], list):
            errors.append(f"Table '{table.get('table', idx)}': 'identity' must be a list")
    
    # Check layer_defaults structure if present
    if "layer_defaults" in config:
        layer_defaults = config["layer_defaults"]
        if not isinstance(layer_defaults, dict):
            errors.append("Field 'layer_defaults' must be a dictionary")
        else:
            for layer in ["bronze", "silver"]:
                if layer in layer_defaults:
                    layer_config = layer_defaults[layer]
                    if not isinstance(layer_config, dict):
                        errors.append(f"layer_defaults.{layer} must be a dictionary")
                    elif "transformers" in layer_config and not isinstance(layer_config["transformers"], list):
                        errors.append(f"layer_defaults.{layer}.transformers must be a list")
    
    return errors


def semantic_checks(config: Dict[str, Any]) -> Tuple[List[str], List[str]]:
    """
    Perform semantic validation checks on configuration.
    
    Args:
        config: Configuration dictionary
        
    Returns:
        Tuple of (errors, warnings)
    """
    errors = []
    warnings = []
    
    # Check for duplicate table names
    tables = config.get("tables", [])
    table_names = [t.get("table") for t in tables if "table" in t]
    seen = set()
    for name in table_names:
        if name in seen:
            errors.append(f"Duplicate table name found: '{name}'")
        seen.add(name)
    
    # Check for missing identity in defaults
    layer_defaults = config.get("layer_defaults", {})
    bronze_defaults = layer_defaults.get("bronze", {})
    silver_defaults = layer_defaults.get("silver", {})
    
    # Warn if identity missing in bronze defaults for tables without explicit identity
    has_bronze_identity = "identity" in bronze_defaults
    has_silver_identity = "identity" in silver_defaults
    
    if not (has_bronze_identity and has_silver_identity):
        for table in tables:
            if "identity" not in table:
                table_name = table.get("table", "unknown")
                if not has_bronze_identity:
                    warnings.append(f"Table '{table_name}' missing identity in bronze defaults")
                # Only warn about silver if bronze is OK (to avoid duplicate warnings)
                elif not has_silver_identity:
                    warnings.append(f"Table '{table_name}' missing identity in silver defaults")
    
    return errors, warnings


def check_redaction_condition(redaction_config: List[Any]) -> List[str]:
    """
    Check redaction conditions for proper string comparison patterns.
    
    Warns if:
    - Missing trim() calls on both sides of equality
    - Case mismatch (lower on left, upper on right)
    
    Args:
        redaction_config: List of redaction configuration dictionaries
        
    Returns:
        List of warning messages
    """
    warnings = []
    
    for redaction in redaction_config:
        if not isinstance(redaction, dict):
            continue
        
        for field, field_config in redaction.items():
            if not isinstance(field_config, dict):
                continue
            
            condition = field_config.get("condition")
            if not condition or not isinstance(condition, str):
                continue
            
            # Skip if no equality comparison
            if "==" not in condition:
                continue
            
            # Check for trim() usage on both sides
            parts = condition.split("==")
            if len(parts) == 2:
                left_side = parts[0]
                right_side = parts[1]
                has_trim_left = "trim(" in left_side
                has_trim_right = "trim(" in right_side
            else:
                has_trim_left = has_trim_right = False
            
            if not (has_trim_left and has_trim_right):
                warnings.append(
                    f"Field '{field}' condition missing trim() on both sides of equality: {condition}"
                )
            
            # Check for case function mismatch
            has_lower = "lower(" in condition
            has_upper = "upper(" in condition
            
            if has_lower and has_upper:
                warnings.append(
                    f"Field '{field}' condition has case function mismatch (lower/upper): {condition}"
                )
    
    return warnings


def validate_single_config(config_path: str, schema_path: str) -> Tuple[bool, bool, List[str]]:
    """
    Validate a single configuration file.
    
    Args:
        config_path: Path to configuration YAML file
        schema_path: Path to JSON schema file
        
    Returns:
        Tuple of (has_errors, has_warnings, messages)
        
    Note:
        Returns 3-tuple on fatal errors (YAML load failure), 2-tuple on success.
        This inconsistency is documented in the QA plan as a known issue.
    """
    messages = []
    
    try:
        loader = ConfigLoader()
        config = loader.load_yaml(config_path)
        
        # Schema validation
        schema_errors = validate_schema(schema_path, config)
        if schema_errors:
            messages.extend([f"SCHEMA ERROR: {e}" for e in schema_errors])
        
        # Semantic validation
        semantic_errors, semantic_warnings = semantic_checks(config)
        if semantic_errors:
            messages.extend([f"SEMANTIC ERROR: {e}" for e in semantic_errors])
        if semantic_warnings:
            messages.extend([f"SEMANTIC WARNING: {w}" for w in semantic_warnings])
        
        # Redaction condition checks
        for table in config.get("tables", []):
            for layer in ["bronze", "silver"]:
                layer_config = table.get(layer, {})
                redaction = layer_config.get("redaction", [])
                redaction_warnings = check_redaction_condition(redaction)
                if redaction_warnings:
                    messages.extend([f"REDACTION WARNING: {w}" for w in redaction_warnings])
        
        has_errors = any("ERROR" in m for m in messages)
        has_warnings = any("WARNING" in m for m in messages)
        
        if not has_errors and not has_warnings:
            messages.append("PASSED: Configuration is valid")
        
        return has_errors, has_warnings, messages
        
    except Exception as e:
        # Fatal error - return 3-tuple (documented inconsistency)
        return True, True, [f"FATAL: Failed to load configuration: {str(e)}"]


def main():
    """
    Main entry point for configuration validation.
    
    Exits with code 1 if no arguments provided or if errors found.
    Exits with code 0 if validation passes (warnings are OK).
    Writes errors/warnings to config_validation_errors.log if any found.
    """
    if len(sys.argv) < 2:
        print("Usage: python config_validator.py <config_path> [schema_path]")
        sys.exit(1)
    
    config_path = sys.argv[1]
    schema_path = sys.argv[2] if len(sys.argv) > 2 else ""
    
    has_errors, has_warnings, messages = validate_single_config(config_path, schema_path)
    
    # Print all messages
    for msg in messages:
        print(msg)
    
    # Write log file if there are errors or warnings
    if has_errors or has_warnings:
        with open("config_validation_errors.log", "w") as f:
            f.write("\n".join(messages))
    
    # Exit with appropriate code
    sys.exit(1 if has_errors else 0)


if __name__ == "__main__":
    main()
