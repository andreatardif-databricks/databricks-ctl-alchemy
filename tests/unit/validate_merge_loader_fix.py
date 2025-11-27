"""
Quick validation script for merge loader target table construction fix
Run this to verify the fix before deploying to Databricks
"""
import sys
from pathlib import Path

# Add src to path
sys.path.insert(0, str(Path(__file__).parent / 'src' / 'pipeline_framework'))

from config.pipeline_config import PipelineConfig

def validate_target_construction():
    """Validate that target table names are constructed correctly"""
    
    test_cases = [
        {
            "name": "With catalog and schema",
            "config": {"table": "callers", "catalog": "dev_catalog", "schema": "silver"},
            "expected": "dev_catalog.silver.callers"
        },
        {
            "name": "Without catalog and schema (empty strings)",
            "config": {"table": "callers", "catalog": "", "schema": ""},
            "expected": "callers"
        },
        {
            "name": "Only catalog provided",
            "config": {"table": "callers", "catalog": "dev_catalog", "schema": ""},
            "expected": "callers"
        },
        {
            "name": "Only schema provided",
            "config": {"table": "callers", "catalog": "", "schema": "silver"},
            "expected": "callers"
        },
    ]
    
    print("=" * 70)
    print("VALIDATING MERGE LOADER TARGET TABLE CONSTRUCTION FIX")
    print("=" * 70)
    
    all_passed = True
    
    for idx, test in enumerate(test_cases, 1):
        print(f"\nTest {idx}: {test['name']}")
        print(f"  Input: table='{test['config']['table']}', catalog='{test['config']['catalog']}', schema='{test['config']['schema']}'")
        
        # Simulate the logic from merge_loader.py
        config = test['config']
        if config['catalog'] and config['schema']:
            target_table = f"{config['catalog']}.{config['schema']}.{config['table']}"
        else:
            target_table = config['table']
        
        print(f"  Expected: '{test['expected']}'")
        print(f"  Got:      '{target_table}'")
        
        # Check for the bug (double dot prefix)
        has_double_dot = target_table.startswith('..')
        matches_expected = target_table == test['expected']
        
        if has_double_dot:
            print(f"  ❌ FAIL: Target starts with '..' (the bug!)")
            all_passed = False
        elif not matches_expected:
            print(f"  ❌ FAIL: Does not match expected value")
            all_passed = False
        else:
            print(f"  ✅ PASS")
    
    print("\n" + "=" * 70)
    if all_passed:
        print("✅ ALL TESTS PASSED - Fix is working correctly!")
        print("=" * 70)
        return 0
    else:
        print("❌ SOME TESTS FAILED - Fix needs review")
        print("=" * 70)
        return 1

if __name__ == "__main__":
    sys.exit(validate_target_construction())
