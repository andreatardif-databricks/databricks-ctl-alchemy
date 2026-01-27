# Databricks notebook source
"""
Chimera Pipeline UAT Test Runner
=================================
Automated end-to-end test suite for validating S3 → Bronze → Silver data flow.

Usage:
------
1. Run in Databricks Notebook:
   %run ./uat_test_runner

2. Execute tests:
   # Run all tests
   runner = UATTestRunner(env="dev")
   results = runner.run_all_tests()

   # Run specific phase
   runner.run_phase("bronze_quality")

3. View report:
   runner.generate_report()

Supported Environments:
-----------------------
- dev: Development environment (ctl_dev_bronze, ctl_dev_silver)
- stg: Staging environment (ctl_stg_bronze, ctl_stg_silver)
- prod: Production environment (ctl_prod_bronze, ctl_prod_silver)
"""

# COMMAND ----------

# MAGIC %md
# MAGIC # 1. Import Dependencies and Initialize

# COMMAND ----------

# COMMAND ----------

# MAGIC %md
# MAGIC # 1. Import Dependencies and Initialize

# COMMAND ----------

import os
import sys
import traceback
from datetime import datetime
from pathlib import Path
from typing import Any

from pyspark.sql import SparkSession
from pyspark.sql.functions import lit

# Add tests package to Python path for Databricks compatibility
try:
    # Try Databricks workspace path first
    notebook_context = dbutils.notebook.entry_point.getDbutils().notebook().getContext()
    notebook_path = notebook_context.notebookPath().get()
    # Get the directory containing the current notebook
    notebook_dir = str(Path(notebook_path).parent)
    # Add the notebook directory to sys.path if not already there
    if notebook_dir not in sys.path:
        sys.path.insert(0, notebook_dir)
        print(f"✅ Added Databricks path: {notebook_dir}")
except (NameError, AttributeError):
    # Fallback for local development (VS Code, etc.)
    try:
        # Use __file__ if available
        current_dir = str(Path(__file__).parent.absolute())
    except NameError:
        # If __file__ is not defined, use current working directory
        current_dir = os.getcwd()

    if current_dir not in sys.path:
        sys.path.insert(0, current_dir)
        print(f"✅ Added local path: {current_dir}")

# Import test modules from tests package
from tests import (
    BronzeLayerTests,
    EndToEndTests,
    SetupTests,
    SilverLayerTests,
    TestResult,
)

# COMMAND ----------


class UATTestRunner:
    """UAT Test Execution Framework"""

    def __init__(self, env: str = "dev", spark: SparkSession = None):
        """
        Initialize test runner

        Args:
            env: Environment name (dev/stg/prod)
            spark: SparkSession instance
        """
        if env not in ["dev", "stg", "prod"]:
            raise ValueError(f"Invalid environment: {env}. Must be dev/stg/prod")

        self.env = env
        self.spark = spark or SparkSession.builder.getOrCreate()
        self.results: list[TestResult] = []

        # Environment configuration
        self.bronze_catalog = f"ctl_{env}_bronze"
        self.silver_catalog = f"ctl_{env}_silver"
        self.schema = "chimeradb"
        self.s3_path = "s3://redpanda-ingest-raw/public/"

        # Initialize test categories
        self.setup_tests = SetupTests(env, self.spark)
        self.bronze_tests = BronzeLayerTests(env, self.spark)
        self.silver_tests = SilverLayerTests(env, self.spark)
        self.e2e_tests = EndToEndTests(env, self.spark)

        print(f"🚀 UAT Test Runner initialized for environment: {env.upper()}")
        print(f"   Bronze Catalog: {self.bronze_catalog}")
        print(f"   Silver Catalog: {self.silver_catalog}")

    # COMMAND ----------

    def _execute_test(self, test_func, test_name: str, phase: str) -> TestResult:
        """
        Execute a single test and capture results

        Args:
            test_func: Test function to execute
            test_name: Test name for reporting
            phase: Test phase category
        """
        start_time = datetime.now()

        try:
            print(f"\n▶️  Running: {test_name}")
            result = test_func()

            execution_time = (datetime.now() - start_time).total_seconds()

            if isinstance(result, tuple):
                status, expected, actual, notes = result
            else:
                status = result
                expected, actual, notes = None, None, ""

            test_result = TestResult(
                test_name=test_name,
                phase=phase,
                status=status,
                expected=expected,
                actual=actual,
                execution_time=execution_time,
                notes=notes,
            )

            # Status icons
            status_icon = {"PASS": "✅", "FAIL": "❌", "SKIP": "⏭️", "ERROR": "🔥"}.get(
                status, "❓"
            )

            print(f"{status_icon} {test_name}: {status} ({execution_time:.2f}s)")
            if notes:
                print(f"   📝 {notes}")

            return test_result

        except Exception as e:
            execution_time = (datetime.now() - start_time).total_seconds()
            error_msg = f"{str(e)}\n{traceback.format_exc()}"

            test_result = TestResult(
                test_name=test_name,
                phase=phase,
                status="ERROR",
                notes=error_msg,
                execution_time=execution_time,
            )

            print(f"🔥 {test_name}: ERROR ({execution_time:.2f}s)")
            print(f"   ⚠️  {str(e)}")

            return test_result

    # COMMAND ----------
    # MAGIC %md
    # MAGIC # 2. Test Phase Definitions

    # COMMAND ----------

    def run_phase(self, phase: str) -> list[TestResult]:
        """
        Run a specific test phase

        Args:
            phase: Test phase name (setup/bronze_quality/silver_transformation/end_to_end)

        Returns:
            List of TestResult objects
        """
        print(f"\n{'=' * 60}")
        print(f"🧪 Running Test Phase: {phase.upper()}")
        print(f"{'=' * 60}")

        # Define test phases
        phase_tests = {
            "setup": [
                (self.setup_tests.test_catalog_permissions, "Catalog Permissions"),
                (self.setup_tests.test_s3_access, "S3 Access"),
                (self.setup_tests.test_tables_exist, "Required Tables Exist"),
                (self.setup_tests.test_privateai_service, "Private AI Service"),
            ],
            "bronze_quality": [
                (self.bronze_tests.test_bronze_merge_behavior, "Bronze Merge Behavior"),
                (self.bronze_tests.test_bronze_load_timestamp, "Bronze Load Timestamp"),
                (self.bronze_tests.test_bronze_record_count, "Bronze Record Count"),
                (self.bronze_tests.test_bronze_data_integrity, "Bronze Data Integrity"),
                (self.bronze_tests.test_bronze_vrd_filtering, "Bronze VRD Filtering"),
            ],
            "silver_transformation": [
                (self.silver_tests.test_silver_type_cast, "Silver Type Cast"),
                (self.silver_tests.test_silver_pii_scrubbing, "Silver PII Scrubbing"),
                (
                    self.silver_tests.test_silver_field_redaction,
                    "Silver Field Redaction",
                ),
                (self.silver_tests.test_silver_phone_trim, "Silver Phone Trim"),
                (
                    self.silver_tests.test_silver_bronze_count_match,
                    "Silver-Bronze Count Match",
                ),
            ],
            "end_to_end": [
                (self.e2e_tests.test_e2e_data_flow, "E2E Data Flow"),
                (self.e2e_tests.test_e2e_table_coverage, "E2E Table Coverage"),
                (self.e2e_tests.test_e2e_data_freshness, "E2E Data Freshness"),
                (
                    self.e2e_tests.test_e2e_transformation_completeness,
                    "E2E Transformation Completeness",
                ),
            ],
        }

        if phase not in phase_tests:
            print(f"❌ Unknown phase: {phase}")
            print(f"Available phases: {list(phase_tests.keys())}")
            return []

        phase_results = []

        for test_func, test_name in phase_tests[phase]:
            result = self._execute_test(test_func, test_name, phase)
            phase_results.append(result)
            self.results.append(result)

        return phase_results

    def run_all_tests(self) -> dict[str, list[TestResult]]:
        """Run all test phases"""
        print(f"\n{'#' * 60}")
        print("# 🚀 Starting Complete UAT Test Suite")
        print(f"# Environment: {self.env.upper()}")
        print(f"# Timestamp: {datetime.now().isoformat()}")
        print(f"{'#' * 60}\n")

        all_results = {}

        phases = ["setup", "bronze_quality", "silver_transformation", "end_to_end"]

        for phase in phases:
            phase_results = self.run_phase(phase)
            all_results[phase] = phase_results

        return all_results

    # COMMAND ----------
    # MAGIC %md
    # MAGIC # 3. Reporting and Export

    # COMMAND ----------

    def generate_report(self) -> None:
        """Generate comprehensive test report"""
        print(f"\n{'=' * 60}")
        print(f"📊 UAT TEST REPORT - {self.env.upper()} Environment")
        print(f"{'=' * 60}\n")

        if not self.results:
            print("❌ No test results available. Run tests first.")
            return

        # Statistics
        total = len(self.results)
        passed = sum(1 for r in self.results if r.status == "PASS")
        failed = sum(1 for r in self.results if r.status == "FAIL")
        skipped = sum(1 for r in self.results if r.status == "SKIP")
        errors = sum(1 for r in self.results if r.status == "ERROR")

        pass_rate = (passed / total * 100) if total > 0 else 0

        print("📈 Overall Statistics:")
        print(f"   Total Tests: {total}")
        print(f"   ✅ Passed: {passed} ({pass_rate:.1f}%)")
        print(f"   ❌ Failed: {failed}")
        print(f"   ⏭️  Skipped: {skipped}")
        print(f"   🔥 Errors: {errors}")
        print("\n")

        # Group by phase
        phases = {}
        for result in self.results:
            if result.phase not in phases:
                phases[result.phase] = []
            phases[result.phase].append(result)

        for phase, phase_results in phases.items():
            phase_passed = sum(1 for r in phase_results if r.status == "PASS")
            phase_total = len(phase_results)

            print(f"📂 Phase: {phase.upper()}")
            print(f"   Progress: {phase_passed}/{phase_total}")

            for result in phase_results:
                status_icon = {
                    "PASS": "✅",
                    "FAIL": "❌",
                    "SKIP": "⏭️",
                    "ERROR": "🔥",
                }.get(result.status, "❓")

                print(f"   {status_icon} {result.test_name}")

                if result.status == "FAIL" and result.notes:
                    print(f"      ⚠️  {result.notes}")

            print()

        # Overall conclusion
        if failed == 0 and errors == 0:
            print("🎉 All tests passed! Pipeline is ready for production.")
        elif failed > 0:
            print(f"⚠️  {failed} test(s) failed. Please review and fix issues.")
        elif errors > 0:
            print(
                f"🔥 {errors} test(s) encountered errors. Please check configuration."
            )

        print(f"\n{'=' * 60}\n")

    def export_results_to_table(self, target_table: str = None) -> None:
        """
        Export test results to Delta table

        Args:
            target_table: Target table name (default: ctl_{env}_bronze.chimeradb.uat_test_results)
        """
        if not target_table:
            target_table = f"{self.bronze_catalog}.{self.schema}.uat_test_results"

        if not self.results:
            print("❌ No results to export")
            return

        # Convert to DataFrame
        results_data = [r.to_dict() for r in self.results]
        df = self.spark.createDataFrame(results_data)

        # Add environment and execution metadata
        df = df.withColumn("environment", lit(self.env))
        df = df.withColumn("test_run_id", lit(datetime.now().strftime("%Y%m%d_%H%M%S")))

        # Write to table
        df.write.format("delta").mode("append").saveAsTable(target_table)

        print(f"✅ Test results exported to: {target_table}")

    def get_summary_stats(self) -> dict[str, Any]:
        """
        Get summary statistics as dictionary

        Returns:
            Dictionary with test statistics
        """
        if not self.results:
            return {}

        total = len(self.results)
        passed = sum(1 for r in self.results if r.status == "PASS")
        failed = sum(1 for r in self.results if r.status == "FAIL")
        skipped = sum(1 for r in self.results if r.status == "SKIP")
        errors = sum(1 for r in self.results if r.status == "ERROR")

        return {
            "environment": self.env,
            "total_tests": total,
            "passed": passed,
            "failed": failed,
            "skipped": skipped,
            "errors": errors,
            "pass_rate": (passed / total * 100) if total > 0 else 0,
            "timestamp": datetime.now().isoformat(),
        }


# COMMAND ----------

# MAGIC %md
# MAGIC # 4. Quick Usage Examples

# COMMAND ----------

# Example 1: Run all tests
# runner = UATTestRunner(env="dev")
# all_results = runner.run_all_tests()
# runner.generate_report()

# Example 2: Run specific phase only
# runner = UATTestRunner(env="stg")
# runner.run_phase("bronze_quality")
# runner.generate_report()

# Example 3: Export results to table
# runner.export_results_to_table()

# Example 4: Get summary stats
# stats = runner.get_summary_stats()
# print(json.dumps(stats, indent=2))

print("✅ UAT Test Runner loaded successfully!")
print("\nUsage:")
print("  runner = UATTestRunner(env='dev')")
print("  runner.run_all_tests()")
print("  runner.generate_report()")
