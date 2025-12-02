#!/usr/bin/env python3
"""
Validate unified multi-table YAML configuration

This test validates that the unified tables.yml configuration is:
1. Valid YAML syntax
2. Has all required fields for both bronze and silver
3. Follows the expected structure
4. Has proper defaults and table definitions

Usage:
    pytest tests/unit/test_config_validation.py
    # Or run directly:
    python tests/unit/test_config_validation.py
"""

import sys
from pathlib import Path

import yaml

# ANSI color codes for pretty output
GREEN = "\033[92m"
RED = "\033[91m"
YELLOW = "\033[93m"
RESET = "\033[0m"


def load_yaml(file_path: Path) -> dict:
    """Load YAML file and return parsed content"""
    try:
        with open(file_path) as f:
            return yaml.safe_load(f)
    except yaml.YAMLError as e:
        print(f"{RED}✗{RESET} YAML syntax error in {file_path}: {e}")
        sys.exit(1)
    except FileNotFoundError:
        print(f"{RED}✗{RESET} File not found: {file_path}")
        sys.exit(1)


def validate_table_definition(table: dict, table_name: str) -> list[str]:
    """Validate a unified table configuration"""
    errors = []

    # Required fields for all tables
    required_fields = ["table", "identity"]
    for field in required_fields:
        if field not in table:
            errors.append(f"Missing required field '{field}' in table {table_name}")

    # Check that bronze and silver sections exist
    if "bronze" not in table:
        errors.append(f"Missing 'bronze' section in table {table_name}")

    if "silver" not in table:
        errors.append(f"Missing 'silver' section in table {table_name}")

    # Validate bronze section
    bronze = table.get("bronze", {})
    if isinstance(bronze, dict):
        # Bronze can be empty dict (uses all defaults)
        pass
    else:
        errors.append(f"'bronze' section must be a dict in table {table_name}")

    # Validate silver section
    silver = table.get("silver", {})
    if not isinstance(silver, dict):
        errors.append(f"'silver' section must be a dict in table {table_name}")

    # Check sequence_by for CDC (required for silver)
    if "sequence_by" not in table:
        errors.append(
            f"Missing 'sequence_by' field in table {table_name} (required for CDC)"
        )

    return errors


def validate_config_structure(config: dict) -> list[str]:
    """Validate overall unified YAML structure"""
    errors = []

    # Check for defaults section
    if "defaults" not in config:
        errors.append("Missing 'defaults' root key in unified config")
        return errors

    defaults = config["defaults"]

    # Check for bronze and silver defaults
    if "bronze" not in defaults:
        errors.append("Missing 'defaults.bronze' section")

    if "silver" not in defaults:
        errors.append("Missing 'defaults.silver' section")

    # Check for tables section
    if "tables" not in config:
        errors.append("Missing 'tables' root key in unified config")
        return errors

    tables = config["tables"]

    if not isinstance(tables, list):
        errors.append("'tables' should be a list")
        return errors

    if len(tables) == 0:
        errors.append("No tables defined in config")

    return errors


def main():
    """Main validation function"""
    print("🔍 Validating Unified Multi-Table Configuration\n")

    # Find YAML file
    base_path = (
        Path(__file__).parent.parent.parent
        / "src"
        / "pipeline_framework"
        / "pipelines"
        / "chimera"
    )
    tables_file = base_path / "tables.yml"

    # Load config
    print("📂 Loading configuration...")
    config = load_yaml(tables_file)
    print(f"   {GREEN}✓{RESET} Unified tables.yml loaded\n")

    all_errors = []
    all_warnings = []

    # Validate structure
    print("📋 Validating structure...")
    structure_errors = validate_config_structure(config)

    if structure_errors:
        all_errors.extend(structure_errors)
        print(f"   {RED}✗{RESET} Structure validation failed")
        for error in structure_errors:
            print(f"      {RED}•{RESET} {error}")
    else:
        print(f"   {GREEN}✓{RESET} Structure valid")
        print(f"   {GREEN}✓{RESET} Bronze defaults present")
        print(f"   {GREEN}✓{RESET} Silver defaults present")

    # If structure is invalid, exit early
    if all_errors:
        print(f"\n{RED}✗ Configuration validation failed!{RESET}\n")
        sys.exit(1)

    print()

    # Validate individual tables
    print("📊 Validating tables...")

    tables = config["tables"]
    print(f"   Total tables: {len(tables)}\n")

    # Validate each table
    print("🔹 Table definitions:")
    for table in tables:
        table_name = table.get("table", "UNNAMED")
        errors = validate_table_definition(table, table_name)
        if errors:
            all_errors.extend(errors)
            print(f"   {RED}✗{RESET} {table_name}")
            for error in errors:
                print(f"      {RED}•{RESET} {error}")
        else:
            print(f"   {GREEN}✓{RESET} {table_name}")

    print()

    # Check for common issues
    print("🔍 Checking for common issues...")

    # Check for duplicate table names
    table_names = [t.get("table", "") for t in tables]
    duplicates = [name for name in table_names if table_names.count(name) > 1]
    if duplicates:
        all_errors.append(f"Duplicate table names found: {', '.join(set(duplicates))}")
        print(f"   {RED}✗{RESET} Duplicate table names: {', '.join(set(duplicates))}")
    else:
        print(f"   {GREEN}✓{RESET} No duplicate table names")

    # Check that all tables have metadata
    tables_without_metadata = [
        t.get("table", "UNNAMED") for t in tables if "metadata" not in t
    ]
    if tables_without_metadata:
        all_warnings.append(
            f"Tables without metadata: {', '.join(tables_without_metadata)}"
        )
        print(
            f"   {YELLOW}⚠{RESET} Tables missing metadata: {', '.join(tables_without_metadata)}"
        )
    else:
        print(f"   {GREEN}✓{RESET} All tables have metadata")

    print()

    # Summary
    print("=" * 60)
    if all_errors:
        print(f"{RED}✗ VALIDATION FAILED{RESET}")
        print(f"\nErrors found: {len(all_errors)}")
        for error in all_errors:
            print(f"  {RED}•{RESET} {error}")
        if all_warnings:
            print(f"\nWarnings: {len(all_warnings)}")
            for warning in all_warnings:
                print(f"  {YELLOW}•{RESET} {warning}")
        sys.exit(1)
    else:
        print(f"{GREEN}✓ VALIDATION PASSED{RESET}")
        print(f"\nTables defined: {len(tables)}")
        print("Configuration format: Unified (bronze + silver in single file)")
        if all_warnings:
            print(f"\nWarnings: {len(all_warnings)}")
            for warning in all_warnings:
                print(f"  {YELLOW}•{RESET} {warning}")
        print(f"\n{GREEN}Configuration is ready for deployment!{RESET}")
        sys.exit(0)


if __name__ == "__main__":
    main()
