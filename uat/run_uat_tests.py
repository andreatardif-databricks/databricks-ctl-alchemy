#!/usr/bin/env python3
"""
Chimera Pipeline UAT Test Wrapper
==================================
Local execution wrapper to trigger UAT tests in Databricks notebooks.

Usage:
------
# Basic usage
python run_uat_tests.py --env dev

# Specify specific test phase
python run_uat_tests.py --env stg --phase bronze_quality

# Export results to table
python run_uat_tests.py --env prod --export-results

# Use specific Databricks profile
python run_uat_tests.py --env dev --profile my-profile

Requirements:
-------------
1. databricks-cli installed: pip install databricks-cli
2. Databricks authentication configured (~/.databrickscfg)
3. Access permissions to target environment

Dependencies:
-------------
- databricks-cli
- requests
"""

import argparse
import json
import os
import sys
import time
from datetime import datetime
from typing import Any

try:
    from databricks_cli.dbfs.api import DbfsApi
    from databricks_cli.runs.api import RunsApi
    from databricks_cli.sdk import ApiClient
    from databricks_cli.workspace.api import WorkspaceApi
except ImportError:
    print("❌ Error: databricks-cli not installed")
    print("   Install with: pip install databricks-cli")
    sys.exit(1)


class UATTestWrapper:
    """UAT Test Execution Wrapper"""

    def __init__(
        self,
        env: str,
        profile: str | None = None,
        host: str | None = None,
        token: str | None = None,
    ):
        """
        Initialize wrapper

        Args:
            env: Environment (dev/stg/prod)
            profile: Databricks CLI profile name
            host: Databricks workspace URL (if not using profile)
            token: Databricks access token (if not using profile)
        """
        self.env = env
        self.profile = profile

        # Initialize Databricks API client
        if profile:
            self.api_client = ApiClient(profile=profile)
        elif host and token:
            self.api_client = ApiClient(host=host, token=token)
        else:
            # Try reading from environment variables
            host = os.getenv("DATABRICKS_HOST")
            token = os.getenv("DATABRICKS_TOKEN")
            if not host or not token:
                raise ValueError(
                    "Must provide either profile, or host+token, or set DATABRICKS_HOST and DATABRICKS_TOKEN env vars"
                )
            self.api_client = ApiClient(host=host, token=token)

        self.runs_api = RunsApi(self.api_client)
        self.workspace_api = WorkspaceApi(self.api_client)
        self.dbfs_api = DbfsApi(self.api_client)

        print(f"✅ Initialized UAT Test Wrapper for {env.upper()} environment")

    def upload_notebook(self, local_path: str, remote_path: str) -> None:
        """
        Upload notebook to Databricks workspace

        Args:
            local_path: Local file path
            remote_path: Databricks workspace path
        """
        print(f"📤 Uploading notebook to {remote_path}...")

        with open(local_path) as f:
            content = f.read()

        # Upload as Python notebook
        self.workspace_api.import_workspace(
            remote_path,
            format="SOURCE",
            language="PYTHON",
            content=content,
            overwrite=True,
        )

        print("✅ Notebook uploaded successfully")

    def run_notebook(
        self,
        notebook_path: str,
        parameters: dict[str, str],
        cluster_id: str | None = None,
    ) -> dict[str, Any]:
        """
        Execute Databricks notebook

        Args:
            notebook_path: Notebook path in workspace
            parameters: Notebook parameters
            cluster_id: Cluster ID (if None, use serverless)

        Returns:
            Execution results
        """
        print(f"\n{'=' * 60}")
        print("🚀 Starting UAT Test Execution")
        print(f"{'=' * 60}")
        print(f"Environment: {self.env.upper()}")
        print(f"Notebook: {notebook_path}")
        print(f"Parameters: {json.dumps(parameters, indent=2)}")
        print(f"{'=' * 60}\n")

        # Build task configuration
        task_config = {
            "notebook_task": {
                "notebook_path": notebook_path,
                "base_parameters": parameters,
            },
            "run_name": f"UAT_Tests_{self.env}_{datetime.now().strftime('%Y%m%d_%H%M%S')}",
        }

        # Use serverless or specified cluster
        if cluster_id:
            task_config["existing_cluster_id"] = cluster_id
        else:
            # Use serverless compute
            task_config["serverless_compute"] = {"id": "auto"}

        # Submit job
        response = self.runs_api.submit_run(**task_config)
        run_id = response["run_id"]

        print(f"✅ Test run submitted with ID: {run_id}")
        print("🔗 View in Databricks UI")

        # Poll and wait for completion
        return self._wait_for_run(run_id)

    def _wait_for_run(self, run_id: int, poll_interval: int = 10) -> dict[str, Any]:
        """
        Wait for job completion and return results

        Args:
            run_id: Run ID
            poll_interval: Polling interval (seconds)
        """
        print("\n⏳ Waiting for test execution to complete...")

        start_time = time.time()

        while True:
            run_info = self.runs_api.get_run(run_id)
            state = run_info["state"]
            life_cycle_state = state.get("life_cycle_state")

            elapsed = int(time.time() - start_time)

            if life_cycle_state in ["PENDING", "RUNNING"]:
                print(f"   [{elapsed}s] Status: {life_cycle_state}...", end="\r")
                time.sleep(poll_interval)
                continue

            # Completed
            result_state = state.get("result_state")

            print(f"\n\n{'=' * 60}")
            print("📊 Test Execution Complete")
            print(f"{'=' * 60}")
            print(f"Run ID: {run_id}")
            print(f"Duration: {elapsed}s")
            print(f"Result: {result_state}")

            if result_state == "SUCCESS":
                print("✅ All tests completed successfully!")
            else:
                print("❌ Tests failed or encountered errors")
                if "state_message" in state:
                    print(f"Message: {state['state_message']}")

            print(f"{'=' * 60}\n")

            return {
                "run_id": run_id,
                "result_state": result_state,
                "duration": elapsed,
                "run_info": run_info,
            }

    def execute_tests(
        self,
        phase: str | None = None,
        export_results: bool = False,
        cluster_id: str | None = None,
    ) -> dict[str, Any]:
        """
        Execute complete test workflow

        Args:
            phase: Test phase (None means all)
            export_results: Whether to export results to table
            cluster_id: Cluster ID
        """
        # Notebook path
        notebook_path = "/Workspace/uat/notebooks/uat_test_runner"

        # Prepare parameters
        parameters = {
            "env": self.env,
            "phase": phase or "all",
            "export_results": str(export_results).lower(),
        }

        # Execute notebook
        result = self.run_notebook(notebook_path, parameters, cluster_id)

        return result


def main():
    """Main function"""
    parser = argparse.ArgumentParser(
        description="Chimera Pipeline UAT Test Wrapper - Execute end-to-end tests",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  # Run all tests in dev environment
  %(prog)s --env dev
  
  # Run only bronze layer tests in stg environment
  %(prog)s --env stg --phase bronze_quality
  
  # Run tests in prod and export results
  %(prog)s --env prod --export-results
  
  # Use specific profile
  %(prog)s --env dev --profile my-databricks-profile
  
  # Use environment variables for authentication
  export DATABRICKS_HOST=https://xxx.cloud.databricks.com
  export DATABRICKS_TOKEN=dapi...
  %(prog)s --env dev
        """,
    )

    # Required arguments
    parser.add_argument(
        "--env",
        required=True,
        choices=["dev", "stg", "prod"],
        help="Target environment",
    )

    # Optional arguments
    parser.add_argument(
        "--phase",
        choices=["setup", "bronze_quality", "silver_transformation", "end_to_end"],
        help="Specify test phase (default: run all)",
    )

    parser.add_argument(
        "--export-results",
        action="store_true",
        help="Export test results to Delta table",
    )

    parser.add_argument("--profile", help="Databricks CLI profile name")

    parser.add_argument(
        "--cluster-id", help="Use specified cluster ID (default: serverless)"
    )

    parser.add_argument(
        "--host", help="Databricks workspace URL (required if not using profile)"
    )

    parser.add_argument(
        "--token", help="Databricks access token (required if not using profile)"
    )

    args = parser.parse_args()

    try:
        # Initialize wrapper
        wrapper = UATTestWrapper(
            env=args.env, profile=args.profile, host=args.host, token=args.token
        )

        # Execute tests
        result = wrapper.execute_tests(
            phase=args.phase,
            export_results=args.export_results,
            cluster_id=args.cluster_id,
        )

        # Set exit code based on results
        if result["result_state"] == "SUCCESS":
            sys.exit(0)
        else:
            sys.exit(1)

    except Exception as e:
        print(f"\n❌ Error: {str(e)}")
        import traceback

        traceback.print_exc()
        sys.exit(1)


if __name__ == "__main__":
    main()
