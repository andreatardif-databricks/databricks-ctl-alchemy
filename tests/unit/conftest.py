"""
Simple conftest for unit tests that don't require Databricks/Spark.

For integration tests that need Spark, set DATABRICKS_CONFIG_PROFILE environment variable.
"""

import pytest
import sys


@pytest.fixture
def mock_spark():
    """Mock SparkSession for unit tests."""
    from unittest.mock import MagicMock
    mock = MagicMock()
    mock.readStream = MagicMock()
    return mock


# Only configure Databricks if explicitly requested
if "--use-databricks" in sys.argv:
    from databricks.connect import DatabricksSession
    from databricks.sdk import WorkspaceClient
    from pyspark.sql import SparkSession
    import os
    from contextlib import contextmanager
    
    def enable_fallback_compute():
        """Enable serverless compute if no compute is specified."""
        conf = WorkspaceClient().config
        if conf.serverless_compute_id or conf.cluster_id or os.environ.get("SPARK_REMOTE"):
            return
        
        url = "https://docs.databricks.com/dev-tools/databricks-connect/cluster-config"
        print("☁️ no compute specified, falling back to serverless compute", file=sys.stderr)
        print(f"  see {url} for manual configuration", file=sys.stderr)
        
        os.environ["DATABRICKS_SERVERLESS_COMPUTE_ID"] = "auto"
    
    @contextmanager
    def allow_stderr_output(config: pytest.Config):
        """Temporarily disable pytest output capture."""
        capman = config.pluginmanager.get_plugin("capturemanager")
        if capman:
            with capman.global_and_fixture_disabled():
                yield
        else:
            yield
    
    def pytest_configure(config: pytest.Config):
        """Configure pytest session."""
        print("pytest_configure...")
        with allow_stderr_output(config):
            enable_fallback_compute()
