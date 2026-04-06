# Post-Migration Data Quality Validation Guide

## Overview

After migrating pipelines to the Alchemy framework, perform a one-time comprehensive data quality comparison to validate that the new pipeline produces equivalent output to the legacy pipeline.

This validation runs in an **existing Databricks environment** (dev or staging) using the already-provisioned workspace and clusters.

This guide explains how to:
1. Identify which tables to compare using `tables.conf`
2. Execute validation scripts
3. Generate report

---

## Separate Post-Load Validation Job

A separate validation job runs after the initial migration load and verifies the new framework against the legacy pipeline without impacting the main migration path.

This job should:
- Discover tables from `tables.conf` so validation stays aligned with pipeline configuration
- Filter a small, deterministic partition or sample from each table instead of comparing full historical volumes
- Apply the same comparison patterns described in this guide: row counts, schema checks, exact/fuzzy column comparisons, and aggregates
- Generate a report with table-level status, mismatch metrics, and summary observations

---

## Setup: Understanding the Migration State

### Validation Environment

Validation runs in your **existing dev or staging Databricks environment**. Choose one:

**Option 1: Dev Environment** (Recommended for initial testing)
- Faster turnaround
- Lower risk if issues found
- Good for iterative validation

**Option 2: Staging Environment** (Recommended for final validation before prod)
- More representative of production data volume
- Better confidence before production cutover

### Pre-Migration State (Legacy Pipeline)

The legacy pipeline has already processed raw data through to the **Silver layer**. In your chosen environment (dev or staging), legacy output is stored in:

```
Catalog: legacy_catalog or legacy-specific catalog name
Schema: schema1 (or environment-specific schema for legacy data)
Tables: account, application__c, follow_up_prompts_ctl, etc.
```

### Post-Migration State (New Alchemy Pipeline)

The new Alchemy pipeline processes the **same raw data** (from Bronze layer) through to the Silver layer. Output is stored in the **same environment**:

```
Catalog: ctl_{env}_silver (e.g., ctl_dev_silver or ctl_stage_silver)
Schema: {salesforcedb|chimeradb|etc.}
Tables: Same table names as legacy
```

### Data Quality Comparison Goal

**Validate that for each table:**
- Row counts match
- Schema matches
- Content matches (with appropriate fuzzy matching for PII-redacted columns)
- Aggregate metrics match (sums, averages, distinct counts)

---

## Step 1: Identify Tables to Compare Using tables.conf

### Understanding tables.conf Structure

Each pipeline has a `tables.conf` file defining all tables:

```yaml
# src/pipeline_framework/pipelines/{pipeline_name}/tables.conf

tables:
  - table: account              # Table name (may include ${affiliate_suffix})
    identity:
      - id                      # Primary key for CDC operations
    silver:                      # Silver layer config
      transformers_extend:
        - redaction             # Applied transformers
      redaction:
        - name: {...}           # Column-specific redaction rules
```

**Key information for validation**:
- `table`: Table name (with `${affiliate_suffix}` substitution)
- `identity`: Primary key columns (essential for join-based comparison)
- `silver.transformers_extend`: Transformers applied (affects expected data state)

### Discovering Tables to Compare

#### Method 1: Parse tables.conf Programmatically

```python
# scripts/discover_tables.py
import yaml
import os
import glob

def load_tables_conf(pipeline_name: str, env: str) -> dict:
    """Load and parse tables.conf for a pipeline."""
    conf_path = f"src/pipeline_framework/pipelines/{pipeline_name}/tables.conf"
    
    with open(conf_path, 'r') as f:
        config = yaml.safe_load(f)
    
    # Resolve ${affiliate_suffix} and other variables
    tables = []
    for table_def in config.get("tables", []):
        table_name = table_def["table"]
        
        # Substitute environment variables
        if "${affiliate_suffix}" in table_name:
            affiliate_suffix = os.getenv("AFFILIATE_SUFFIX", "ctl")
            table_name = table_name.replace("${affiliate_suffix}", affiliate_suffix)
        
        # Extract identity columns (primary key)
        identity = table_def.get("identity", [])
        
        # Check if silver layer is configured
        has_silver = "silver" in table_def
        
        if has_silver:
            tables.append({
                "name": table_name,
                "identity_columns": identity,
                "transformers": table_def["silver"].get("transformers_extend", []),
                "redaction_rules": table_def["silver"].get("redaction", {}),
            })
    
    return tables

# Usage
salesforce_tables = load_tables_conf("salesforce", env="prod")
chimera_tables = load_tables_conf("chimera", env="prod")

print(f"Salesforce tables to validate: {[t['name'] for t in salesforce_tables]}")
print(f"Chimera tables to validate: {[t['name'] for t in chimera_tables]}")
```

## Source-Level Validation Configuration

To keep validation consistent across a source, define the default checks at the source level rather than only in the per-run table config. A source-level validation config lives alongside `tables.conf` in the source pipeline directory and specifies the rule set that applies to that source's tables.

Example source-level config for `salesforce`:

```yaml
# src/pipeline_framework/pipelines/salesforce/validation.conf
validation_defaults:
  record_count:
    tolerance_pct: 5
  schema:
    strict: false
  exact_match:
    exclude_columns: [name, firstname, lastname, phone, email]
  aggregate:
    metrics: [count, distinct_count]

# Optional per-table overrides for special cases
table_overrides:
  account:
    exact_match:
      columns: [id, account_number, created_date, status]
  follow_up_prompts_ctl:
    record_count:
      tolerance_pct: 3
```

When generating per-run validation config, apply these source defaults to every table for that source, with optional per-table overrides defined in the same source-level config.

Benefits:
- Standardizes validation across all tables for a given source
- Reduces duplication in run-specific config files
- Makes it easier to update checks when source validation policy changes

---

## Important Considerations for Legacy vs. New Comparison

#### Schema Comparison

**Strict=false** allows for:
- New columns added in new pipeline (backward compatible)
- Column reordering
- Type upgrades (e.g., int → long)

**Strict=true** requires exact schema match; use only if confident.

#### Fuzzy Matching for Partially Redacted Columns

When redaction logic differs between legacy and new pipelines, use **Levenshtein distance** to measure similarity:

**Scenario 1: Fully redacted (legacy vs. new)**
```yaml
# Legacy output:
name: "John O'Brien"

# New pipeline with full redaction:
name: "[redacted]"

# Exact match fails; skip validation on this column
validation_rules:
  - type: exact_match
    exclude_columns: [name, firstname, lastname]
```

**Scenario 2: Partially redacted (different logic, check similarity)**
```yaml
# Legacy output (redaction logic):
name: "John O*****"
phone: "(555) ***-****"
email: "j***** @example.com"

# New pipeline (different redaction logic):
name: "J*** O'Brien"  # Only first letter visible
phone: "(555) ***-****"  # Same logic
email: "****@example.com"  # Different mask pattern

# Use Levenshtein distance to check similarity
# Even though patterns differ, both are redacting the same data
validation_rules:
  - type: levenshtein_match
    columns:
      name:
        max_distance: 5  # Allow up to 5 character differences
        normalize_by: string_length  # Distance scales with string length
      email:
        max_distance: 10
        normalize_by: string_length
```

**Scenario 3: Partial masking with consistent patterns**
```yaml
# Both pipelines partially mask, but slightly differently:

# Legacy: Show last 4 digits of phone
phone: "(555) ***-1234"

# New: Show last 4 and first 3 of phone  
phone: "(555) ***-1234"  # Same!

# Use exact match if patterns align
validation_rules:
  - type: exact_match
    columns: [phone]  # These will match
```

### When to Use Levenshtein Distance

Use Levenshtein distance when:
1. **Redaction logic changed** between pipelines (different mask patterns)
2. **Partial masking** with visible components (first/last chars, numbers, etc.)
3. **Want to validate** that the same data is being protected (even if masks differ)
4. **Acceptable tolerance** exists for minor formatting differences

### When to Skip Comparison

Skip column comparison when:
1. **Fully redacted** in new pipeline but not in legacy (skip the column)
2. **New transformers added** that legacy didn't have
3. **Data semantics changed** (e.g., legacy had raw phone, new has formatted phone)

```yaml
validation_rules:
  - type: exact_match
    # Only compare columns that exist in both pipelines with same semantics
    columns: [id, account_number, created_date, status]
    # Skip PII that may be differently redacted
    exclude_columns: [name, firstname, lastname, phone, email, address]
```

### Understanding Levenshtein Distance for Partial Redaction

When redaction logic differs between legacy and new pipelines, **Levenshtein distance** measures how many character edits (insertions, deletions, substitutions) are needed to transform one string to another. This allows flexible validation of partially redacted columns.

**Example: Comparing partially redacted phone numbers**

```
Legacy redaction:     "(555) ***-1234"   (shows area code + last 4 digits)
New redaction:        "(555) ***-1***"   (shows area code + first digit + last digit)
Levenshtein distance: 3 character differences
```

Despite different masking patterns, both protect sensitive data while revealing enough for partial matching.

**Configuration for flexible matching**:

```yaml
validation_rules:
  - type: levenshtein_match
    columns:
      phone:
        max_distance: 5          # Allow up to 5 character differences
        normalize_by: string_length  # Scale tolerance by string length
      email:
        max_distance: 10
        normalize_by: string_length
      name:
        max_distance: 3
        normalize_by: fixed_distance  # Fixed tolerance, not scaled
```

**How it works**:

1. **Extract columns** from both tables (legacy and new)
2. **Join on primary keys** to match corresponding rows
3. **Calculate Levenshtein distance** for each column in each row
4. **Apply tolerance threshold**:
   - `normalize_by: "fixed_distance"` → Distance ≤ max_distance (e.g., ≤ 5 chars)
   - `normalize_by: "string_length"` → Distance scales with string length
     - Short strings (< 50 chars): tolerance = string_length / 50 * max_distance
     - Example: 20-char string with max_distance=5 → allowed distance = 2 chars

5. **Calculate match rate**: Percent of rows where distance is within tolerance
6. **Pass/Fail**: Default threshold is 95% match rate

**Real-world example**:

```
Row ID: ACC-001
Legacy name:    "John O'Brien"
New name:       "John Obrien"        (apostrophe removed by new processor)
Distance:       1
Max allowed:    3
Status:         ✅ PASS

Row ID: ACC-002
Legacy name:    "Mary Smith"
New name:       "Maty Smith"         (typo? or character encoding issue)
Distance:       1
Max allowed:    3
Status:         ✅ PASS (within tolerance, investigate if needed)

Row ID: ACC-003
Legacy name:    "Alexander Hamilton"
New name:       "Alex Hamilton"      (nickname vs. full name - business logic change)
Distance:       8
Max allowed:    3
Status:         ❌ FAIL (distance exceeds tolerance, investigate root cause)
```

**When to use Levenshtein distance**:

✅ Use when:
- Redaction patterns differ but protect same data
- Partial masking with formatting variations
- Want to validate data protection without requiring exact mask match
- Acceptable variance in redaction output (e.g., spacing, truncation)

❌ Skip when:
- Fully redacted "[redacted]" (use exact match or skip)
- Data semantics changed (e.g., legacy raw → new masked)
- Exact values must match (use exact_match type)

---

## Step 3: Execute Validation Script

### Create Validation Script

```python
# scripts/post_migration_validation.py
import argparse
import json
from datetime import datetime
from pyspark.sql import SparkSession
import yaml

def load_config(config_file: str) -> dict:
    """Load validation configuration from YAML."""
    with open(config_file, 'r') as f:
        return yaml.safe_load(f)

def validate_record_count(spark, legacy_table, new_table, tolerance_pct) -> dict:
    """Validate record counts between legacy and new tables."""
    legacy_count = spark.sql(f"SELECT COUNT(*) as cnt FROM {legacy_table}").collect()[0]["cnt"]
    new_count = spark.sql(f"SELECT COUNT(*) as cnt FROM {new_table}").collect()[0]["cnt"]
    
    variance_pct = abs(legacy_count - new_count) / legacy_count * 100 if legacy_count > 0 else 0
    passed = variance_pct <= tolerance_pct
    
    return {
        "validation_type": "record_count",
        "legacy_count": legacy_count,
        "new_count": new_count,
        "variance_pct": round(variance_pct, 2),
        "tolerance_pct": tolerance_pct,
        "passed": passed,
        "status": "PASSED" if passed else "FAILED"
    }

def validate_schema(spark, legacy_table, new_table) -> dict:
    """Validate schema compatibility."""
    legacy_schema = spark.table(legacy_table).schema
    new_schema = spark.table(new_table).schema
    
    legacy_cols = {f.name: f.dataType for f in legacy_schema}
    new_cols = {f.name: f.dataType for f in new_schema}
    
    missing_cols = set(legacy_cols.keys()) - set(new_cols.keys())
    extra_cols = set(new_cols.keys()) - set(legacy_cols.keys())
    type_mismatches = []
    
    for col in legacy_cols:
        if col in new_cols and str(legacy_cols[col]) != str(new_cols[col]):
            type_mismatches.append({
                "column": col,
                "legacy_type": str(legacy_cols[col]),
                "new_type": str(new_cols[col])
            })
    
    passed = len(missing_cols) == 0 and len(type_mismatches) == 0
    
    return {
        "validation_type": "schema",
        "legacy_column_count": len(legacy_cols),
        "new_column_count": len(new_cols),
        "missing_columns": list(missing_cols),
        "extra_columns": list(extra_cols),
        "type_mismatches": type_mismatches,
        "passed": passed,
        "status": "PASSED" if passed else "FAILED"
    }

def validate_exact_match(spark, legacy_table, new_table, identity_cols, compare_cols) -> dict:
    """Validate exact match on specified columns."""
    legacy_df = spark.sql(f"SELECT {','.join(identity_cols + compare_cols)} FROM {legacy_table}")
    new_df = spark.sql(f"SELECT {','.join(identity_cols + compare_cols)} FROM {new_table}")
    
    # Join on identity and compare
    joined = legacy_df.alias("l").join(
        new_df.alias("n"),
        on=[f"l.{col} = n.{col}" for col in identity_cols],
        how="outer"
    )
    
    # Flag mismatches
    from pyspark.sql import functions as F
    mismatch_conditions = []
    for col in compare_cols:
        mismatch_conditions.append(F.col(f"l.{col}") != F.col(f"n.{col}"))
    
    if mismatch_conditions:
        has_mismatch = mismatch_conditions[0]
        for cond in mismatch_conditions[1:]:
            has_mismatch = has_mismatch | cond
    else:
        has_mismatch = False
    
    mismatches = joined.filter(has_mismatch).count() if mismatch_conditions else 0
    total_compared = joined.count()
    passed = mismatches == 0
    
    return {
        "validation_type": "exact_match",
        "columns_compared": compare_cols,
        "total_compared": total_compared,
        "mismatches": mismatches,
        "mismatch_rate_pct": round(mismatches / total_compared * 100, 2) if total_compared > 0 else 0,
        "passed": passed,
        "status": "PASSED" if passed else "FAILED"
    }

def validate_aggregates(spark, legacy_table, new_table, agg_columns) -> dict:
    """Validate aggregate metrics."""
    from pyspark.sql import functions as F
    
    legacy_agg = spark.sql(f"""
        SELECT 
            COUNT(*) as record_count,
            COUNT(DISTINCT {agg_columns[0]}) as distinct_count
        FROM {legacy_table}
    """).collect()[0]
    
    new_agg = spark.sql(f"""
        SELECT 
            COUNT(*) as record_count,
            COUNT(DISTINCT {agg_columns[0]}) as distinct_count
        FROM {new_table}
    """).collect()[0]
    
    count_match = legacy_agg["record_count"] == new_agg["record_count"]
    distinct_match = legacy_agg["distinct_count"] == new_agg["distinct_count"]
    passed = count_match and distinct_match
    
    return {
        "validation_type": "aggregate",
        "legacy_record_count": legacy_agg["record_count"],
        "new_record_count": new_agg["record_count"],
        "legacy_distinct_count": legacy_agg["distinct_count"],
        "new_distinct_count": new_agg["distinct_count"],
        "count_match": count_match,
        "distinct_match": distinct_match,
        "passed": passed,
        "status": "PASSED" if passed else "FAILED"
    }

def validate_levenshtein_match(spark, legacy_table, new_table, identity_cols, 
                               fuzzy_columns: dict) -> dict:
    """
    Validate partially redacted columns using Levenshtein distance.
    
    Useful when redaction logic differs between legacy and new pipelines,
    but both are protecting similar data.
    
    Args:
        spark: SparkSession
        legacy_table: Legacy table FQN
        new_table: New table FQN
        identity_cols: List of primary key columns for joining
        fuzzy_columns: Dict of column_name -> {max_distance, normalize_by}
                      Example: {"name": {"max_distance": 5, "normalize_by": "string_length"}}
    
    Returns:
        Validation result dict with match rates
    """
    from pyspark.sql import functions as F
    
    if not fuzzy_columns:
        return {"validation_type": "levenshtein_match", "status": "SKIPPED", 
                "reason": "No columns configured"}
    
    # Get relevant columns
    select_cols = identity_cols + list(fuzzy_columns.keys())
    legacy_df = spark.sql(f"SELECT {','.join(select_cols)} FROM {legacy_table}")
    new_df = spark.sql(f"SELECT {','.join(select_cols)} FROM {new_table}")
    
    # Join on identity columns
    join_condition = " AND ".join([f"l.{col} = n.{col}" for col in identity_cols])
    joined = legacy_df.alias("l").join(
        new_df.alias("n"),
        condition=F.expr(join_condition),
        how="inner"
    )
    
    # Calculate Levenshtein distance for each fuzzy column
    results_by_column = {}
    total_matches = 0
    total_rows = joined.count()
    
    for col_name, config in fuzzy_columns.items():
        max_distance = config.get("max_distance", 5)
        normalize_by = config.get("normalize_by", "fixed_distance")  # or "string_length"
        
        # Calculate Levenshtein distance between legacy and new values
        distance_col = F.levenshtein(F.col(f"l.{col_name}"), F.col(f"n.{col_name}"))
        
        # Determine if distance is acceptable
        if normalize_by == "string_length":
            # Tolerance scales with string length
            allowed_distance = (F.length(F.col(f"l.{col_name}")) / 50 * max_distance).cast("long")
            within_tolerance = distance_col <= allowed_distance
        else:
            # Fixed distance tolerance
            within_tolerance = distance_col <= max_distance
        
        # Count matches and mismatches
        matches = joined.filter(within_tolerance).count()
        mismatches = total_rows - matches
        
        results_by_column[col_name] = {
            "column": col_name,
            "matches": matches,
            "mismatches": mismatches,
            "match_rate_pct": round(matches / total_rows * 100, 2) if total_rows > 0 else 0,
            "max_distance_allowed": max_distance,
            "normalize_by": normalize_by
        }
        
        total_matches += matches
    
    # Overall pass if all columns have acceptable match rates (e.g., 95%+)
    overall_match_rate = total_matches / (len(fuzzy_columns) * total_rows) * 100 if total_rows > 0 else 0
    passed = overall_match_rate >= 95.0  # 95% threshold
    
    return {
        "validation_type": "levenshtein_match",
        "total_rows_compared": total_rows,
        "columns_checked": results_by_column,
        "overall_match_rate_pct": round(overall_match_rate, 2),
        "passed": passed,
        "status": "PASSED" if passed else "FAILED",
        "details": "Validates that partially redacted columns are sufficiently similar. "
                   "Useful when redaction logic differs but both protect the same data."
    }

def run_table_validation(spark, table_config: dict) -> dict:
    """Run all validations for a single table."""
    print(f"\nValidating {table_config['table_name']}...")
    
    legacy_fqn = (f"{table_config['legacy_location']['catalog']}."
                  f"{table_config['legacy_location']['schema']}."
                  f"{table_config['legacy_location']['table']}")
    new_fqn = (f"{table_config['new_location']['catalog']}."
               f"{table_config['new_location']['schema']}."
               f"{table_config['new_location']['table']}")
    
    results = {
        "table": table_config["table_name"],
        "legacy_table": legacy_fqn,
        "new_table": new_fqn,
        "validations": []
    }
    
    # Run validations
    for rule in table_config.get("validation_rules", []):
        rule_type = rule["type"]
        
        if rule_type == "record_count":
            result = validate_record_count(spark, legacy_fqn, new_fqn, rule["tolerance_pct"])
        elif rule_type == "schema":
            result = validate_schema(spark, legacy_fqn, new_fqn)
        elif rule_type == "exact_match":
            result = validate_exact_match(spark, legacy_fqn, new_fqn, 
                                         table_config["identity_columns"],
                                         rule.get("columns", []))
        elif rule_type == "levenshtein_match":
            result = validate_levenshtein_match(spark, legacy_fqn, new_fqn,
                                               table_config["identity_columns"],
                                               rule.get("columns", {}))
        elif rule_type == "aggregate":
            result = validate_aggregates(spark, legacy_fqn, new_fqn, rule.get("columns", []))
        else:
            result = {"validation_type": rule_type, "status": "SKIPPED", "reason": "Not implemented"}
        
        results["validations"].append(result)
        print(f"  {rule_type}: {result['status']}")
    
    # Summary
    all_passed = all(v.get("passed", False) for v in results["validations"] if "passed" in v)
    results["all_passed"] = all_passed
    
    return results

def main():
    parser = argparse.ArgumentParser(description="Post-migration data quality validation")
    parser.add_argument("--config", required=True, help="Path to validation_config.yml")
    parser.add_argument("--run", required=True, help="Name of validation run from config")
    parser.add_argument("--output", default="validation_results.json", help="Output JSON file")
    args = parser.parse_args()
    
    spark = SparkSession.builder.appName("DataQualityValidation").getOrCreate()
    
    config = load_config(args.config)
    run_config = config["validation_runs"][args.run]
    
    print(f"Starting validation run: {args.run}")
    print(f"Description: {run_config['description']}")
    
    all_results = {
        "run_name": args.run,
        "timestamp": datetime.now().isoformat(),
        "tables": []
    }
    
    for table_config in run_config["tables"]:
        result = run_table_validation(spark, table_config)
        all_results["tables"].append(result)
    
    # Summary
    total_tables = len(all_results["tables"])
    passed_tables = sum(1 for t in all_results["tables"] if t["all_passed"])
    failed_tables = total_tables - passed_tables
    
    all_results["summary"] = {
        "total_tables": total_tables,
        "passed_tables": passed_tables,
        "failed_tables": failed_tables,
        "overall_status": "PASSED" if failed_tables == 0 else "FAILED"
    }
    
    print(f"\n{'='*60}")
    print(f"VALIDATION SUMMARY")
    print(f"{'='*60}")
    print(f"Total tables: {total_tables}")
    print(f"Passed: {passed_tables}")
    print(f"Failed: {failed_tables}")
    print(f"Overall status: {all_results['summary']['overall_status']}")
    
    # Write results
    with open(args.output, 'w') as f:
        json.dump(all_results, f, indent=2, default=str)
    
    print(f"\nResults written to {args.output}")
    
    return 0 if failed_tables == 0 else 1

if __name__ == "__main__":
    exit(main())
```

### Run Validation in Your Environment

This validation is executed using Databricks Jobs in the target environment (dev or staging). The job launches a Spark task that runs the validation script with the configured source and table-level validation rules.

**Recommended execution approach:**
1. Create a Databricks Job in the target environment.
2. Use a transient cluster configured for the validation workload.
3. Point the job to the validation Python script and pass the config parameters.

### Expected Output

```json
{
  "run_name": "salesforce_migration_dev",
  "timestamp": "2024-01-15T14:32:00",
  "tables": [
    {
      "table": "account",
      "legacy_table": "legacy_salesforce.schema1.account",
      "new_table": "ctl_dev_silver.salesforcedb.account",
      "validations": [
        {
          "validation_type": "record_count",
          "legacy_count": 1000000,
          "new_count": 995000,
          "variance_pct": 0.5,
          "tolerance_pct": 5.0,
          "passed": true,
          "status": "PASSED"
        },
        {
          "validation_type": "schema",
          "legacy_column_count": 42,
          "new_column_count": 45,
          "missing_columns": [],
          "extra_columns": ["load_timestamp"],
          "type_mismatches": [],
          "passed": true,
          "status": "PASSED"
        },
        {
          "validation_type": "exact_match",
          "columns_compared": ["id"],
          "total_compared": 995000,
          "mismatches": 0,
          "mismatch_rate_pct": 0.0,
          "passed": true,
          "status": "PASSED"
        },
        {
          "validation_type": "levenshtein_match",
          "total_rows_compared": 995000,
          "columns_checked": {
            "name": {
              "column": "name",
              "matches": 993750,
              "mismatches": 1250,
              "match_rate_pct": 99.87,
              "max_distance_allowed": 5,
              "normalize_by": "string_length"
            },
            "phone": {
              "column": "phone",
              "matches": 994500,
              "mismatches": 500,
              "match_rate_pct": 99.95,
              "max_distance_allowed": 3,
              "normalize_by": "string_length"
            },
            "billingstreet": {
              "column": "billingstreet",
              "matches": 992000,
              "mismatches": 3000,
              "match_rate_pct": 99.70,
              "max_distance_allowed": 10,
              "normalize_by": "string_length"
            }
          },
          "overall_match_rate_pct": 99.84,
          "passed": true,
          "status": "PASSED",
          "details": "Validates that partially redacted columns are sufficiently similar. Useful when redaction logic differs but both protect the same data."
        },
        {
          "validation_type": "aggregate",
          "legacy_record_count": 1000000,
          "new_record_count": 995000,
          "legacy_distinct_count": 1000000,
          "new_distinct_count": 995000,
          "count_match": false,
          "distinct_match": false,
          "passed": false,
          "status": "FAILED"
        }
      ],
      "all_passed": false
    }
  ],
  "summary": {
    "total_tables": 12,
    "passed_tables": 11,
    "failed_tables": 1,
    "overall_status": "FAILED"
  }
}
```

---

## Step 4: Interpret Results and Decide Next Steps

### Passing Validation (all_passed=true)

✅ **Action**: Proceed with cutover
- New pipeline produces equivalent output
- Legacy pipeline can be retired
- Document baseline metrics for future monitoring

### Partial Failures (some tables pass, others fail)

⚠️ **Action**: Investigate failures
1. Review failed table's validation results
2. For each failure:
   - **Record count mismatch**: Check for data lag, soft deletes, or filtering differences
   - **Schema mismatch**: Confirm if intentional (new columns) or error
   - **Content mismatch**: Sample mismatched rows to understand pattern
3. If differences are acceptable:
   - Update tolerance thresholds in config
   - Document why (e.g., "new pipeline filters null IDs")
4. If differences indicate bugs:
   - Fix new pipeline logic
   - Rerun validation
   - Verify fix resolves issue

### Total Failure (all_passed=false across multiple tables)

❌ **Action**: Stop and diagnose
1. Check new pipeline execution logs for errors
2. Verify raw data was processed correctly
3. Check for:
   - Schema mismatches in Bronze layer
   - Transformer configuration errors
   - Merge/CDC flow issues
4. Run diagnostics:
   ```python
   # Are there any records in new pipeline?
   spark.sql("SELECT COUNT(*) FROM ctl_prod_silver.salesforcedb.account").show()
   
   # Check schema
   spark.table("ctl_prod_silver.salesforcedb.account").printSchema()
   
   # Sample data
   spark.sql("SELECT * FROM ctl_prod_silver.salesforcedb.account LIMIT 10").show()
   ```

---

## Step 5: Document Results

### Create Validation Report

Use the JSON output to create a summary document:

```markdown
# Post-Migration Validation Report

## Validation Date
2024-01-15

## Summary
- **Total Tables Validated**: 12
- **Passed**: 11
- **Failed**: 1
- **Overall Status**: FAILED

## Results by Pipeline

### Salesforce (11/12 tables passed)
| Table | Record Count | Schema | Content | Aggregate | Status |
|-------|--------------|--------|---------|-----------|--------|
| account | ✅ PASS | ✅ PASS | ✅ PASS | ❌ FAIL | FAILED |
| application__c | ✅ PASS | ✅ PASS | ✅ PASS | ✅ PASS | PASSED |
| cohort__c | ✅ PASS | ✅ PASS | ✅ PASS | ✅ PASS | PASSED |

## Failure Analysis

### Table: account
- **Issue**: Aggregate validation failed (record counts differ by 0.5%)
- **Root Cause**: Legacy pipeline has 1,000,000 records; new pipeline has 995,000 (soft-deleted records excluded)
- **Impact**: Minor; within tolerance
- **Resolution**: Proceed with cutover; monitor for continued drift

## Recommendations
1. ✅ Approve cutover for all tables except "account"
2. ⚠️ Investigate "account" discrepancy before production
3. ✅ Set up post-cutover monitoring to track metrics
4. ✅ Archive legacy pipeline after successful cutover

## Sign-Off
- Validated by: Data Engineer
- Date: 2024-01-15
- Approved for cutover: ✅ Yes
```

### Archive Validation Configuration

Save the validation config and results for future reference:

```bash
mkdir -p validation_results/2024-01-15
cp validation_config.yml validation_results/2024-01-15/
cp validation_results_salesforce.json validation_results/2024-01-15/
cp validation_results_chimera.json validation_results/2024-01-15/
# Commit to git for audit trail
git add validation_results/
git commit -m "Post-migration validation results for 2024-01-15"
```

---

## Appendix: Automated Table Discovery from tables.conf

If managing many pipelines, automate table discovery:

```python
# scripts/generate_validation_config.py
import yaml
import os
from pathlib import Path

def generate_validation_config(env: str, output_file: str):
    """Generate validation_config.yml by discovering all tables.conf files."""
    
    pipelines_dir = Path("src/pipeline_framework/pipelines")
    validation_runs = {}
    
    for pipeline_dir in pipelines_dir.iterdir():
        if not pipeline_dir.is_dir():
            continue
        
        tables_conf = pipeline_dir / "tables.conf"
        if not tables_conf.exists():
            continue
        
        pipeline_name = pipeline_dir.name
        print(f"Processing {pipeline_name}...")
        
        with open(tables_conf, 'r') as f:
            config = yaml.safe_load(f)
        
        tables = []
        for table_def in config.get("tables", []):
            table_name = table_def["table"]
            
            # Substitute variables
            if "${affiliate_suffix}" in table_name:
                affiliate_suffix = os.getenv("AFFILIATE_SUFFIX", "ctl")
                table_name = table_name.replace("${affiliate_suffix}", affiliate_suffix)
            
            # Skip if no silver config
            if "silver" not in table_def:
                continue
            
            identity_cols = table_def.get("identity", ["id"])
            
            # Determine schema based on pipeline
            if pipeline_name == "salesforce":
                source_schema = "salesforcedb"
            elif pipeline_name == "chimera":
                source_schema = "chimeradb"
            elif pipeline_name == "alchemer":
                source_schema = "alchemerdb"
            else:
                source_schema = "unknown"
            
            table_config = {
                "table_name": table_name,
                "legacy_location": {
                    "catalog": f"legacy_{pipeline_name}_catalog",  # Update to actual legacy catalog
                    "schema": "schema1",
                    "table": table_name
                },
                "new_location": {
                    "catalog": f"ctl_{env}_silver",
                    "schema": source_schema,
                    "table": table_name
                },
                "identity_columns": identity_cols,
                "validation_rules": [
                    {"type": "record_count", "tolerance_pct": 5},
                    {"type": "schema", "strict": False},
                    {"type": "exact_match", "columns": identity_cols},
                    {"type": "aggregate", "columns": identity_cols, "metrics": ["count", "distinct_count"]}
                ]
            }
            tables.append(table_config)
        
        validation_runs[f"{pipeline_name}_migration"] = {
            "description": f"Compare {pipeline_name} tables: legacy schema1 → new ctl_{env}_silver",
            "environment": env,
            "tables": tables
        }
    
    config = {"validation_runs": validation_runs}
    
    with open(output_file, 'w') as f:
        yaml.dump(config, f, default_flow_style=False)
    
    print(f"Generated {output_file}")

# Usage
if __name__ == "__main__":
    generate_validation_config(env="prod", output_file="validation_config_auto.yml")
```

Run to auto-generate config:

```bash
# Set environment variables as needed
export AFFILIATE_SUFFIX=ctl
python scripts/generate_validation_config.py
```

---

## Levenshtein Distance Validation: Handling Partial Redaction Differences

### Why Levenshtein Distance?

When redaction logic differs between legacy and new pipelines, exact string matching fails unnecessarily. **Levenshtein distance** provides a principled way to validate that:

- Both pipelines are protecting sensitive data
- The masking patterns differ but achieve the same goal
- Data quality is equivalent despite different redaction algorithms

### Key Advantages

| Aspect | Exact Match | Levenshtein Distance |
|--------|-------------|----------------------|
| Redaction pattern change | ❌ FAIL | ✅ PASS (if similar enough) |
| Partial masking variations | ❌ FAIL | ✅ PASS |
| Formatting differences | ❌ FAIL | ✅ PASS |
| Full data protection validation | ✅ PASS | ✅ PASS |

### Configuration Recommendations

**For critical PII columns** (name, email, phone):
```yaml
levenshtein_match:
  name:
    max_distance: 5
    normalize_by: string_length
  phone:
    max_distance: 3
    normalize_by: string_length
  email:
    max_distance: 5
    normalize_by: string_length
```

**For less critical PII** (addresses, etc.):
```yaml
levenshtein_match:
  billingstreet:
    max_distance: 10
    normalize_by: string_length
  billingcity:
    max_distance: 5
    normalize_by: string_length
```

### Interpreting Results

The validation output shows match rates per column:

```json
{
  "levenshtein_match": {
    "name": {
      "match_rate_pct": 99.87,  // 99.87% of rows are within tolerance
      "mismatches": 1250        // 1,250 rows exceed tolerance
    },
    "overall_match_rate_pct": 99.84,  // Average across all columns
    "passed": true  // True if >= 95% match rate
  }
}
```

**Interpreting mismatch_rate**:
- **99%+**: Excellent; minor redaction logic differences
- **95-99%**: Good; acceptable differences in masking patterns
- **90-95%**: Investigate; may indicate data quality issues
- **< 90%**: Fail; significant differences require root cause analysis

### Troubleshooting Levenshtein Failures

If levenshtein_match fails with > 5% mismatches:

1. **Sample the mismatches**:
   ```sql
   SELECT l.id, l.name as legacy_name, n.name as new_name,
          levenshtein(l.name, n.name) as distance
   FROM legacy_table l
   JOIN new_table n ON l.id = n.id
   WHERE levenshtein(l.name, n.name) > 5
   LIMIT 100
   ```

2. **Analyze patterns**:
   - Are mismatches concentrated in certain types (e.g., special characters)?
   - Is the new pipeline applying additional transformations (e.g., lowercase)?
   - Are there encoding differences (UTF-8 vs. ASCII)?

3. **Decide next steps**:
   - If acceptable: Increase max_distance tolerance
   - If indicates bugs: Fix new pipeline redaction logic
   - If legitimate difference: Document and approve

---

## Summary

This one-time validation approach:

1. **Uses tables.conf** to identify which tables to compare
2. **Defines legacy vs. new locations** in a config file
3. **Runs automated validation** with multiple strategies:
   - Exact match for primary keys and non-PII data
   - Levenshtein distance for partially redacted PII columns
   - Record count and schema validation
   - Aggregate metrics (counts, distinct values)
4. **Produces detailed reports** with per-column match rates
5. **Documents results** for audit trail and cutover approval

### Validation Strategy Summary

| Column Type | Validation Type | Tolerance |
|-------------|-----------------|-----------|
| Primary keys (id, account_id) | Exact match | 0% |
| Dates, amounts, status | Exact match | 0.01% (for rounding) |
| Partially redacted PII (name, phone) | Levenshtein distance | max_distance=3-5 |
| Addresses, descriptions | Levenshtein distance | max_distance=5-10 |
| Record counts, aggregates | Record count + aggregate | 5% tolerance |

After successful validation, retire the legacy pipeline and monitor the new pipeline for continued data quality.
