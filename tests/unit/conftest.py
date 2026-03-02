"""
Simple conftest for unit tests that don't require Databricks/Spark.

For integration tests that need Spark, set DATABRICKS_CONFIG_PROFILE environment variable.
"""

import pytest
import sys


@pytest.hookimpl(tryfirst=True)
def pytest_configure(config: pytest.Config):
    """
    Configure pytest session for unit tests.
    
    Unit tests don't require Databricks connection, so we override the parent
    conftest's pytest_configure to avoid initializing DatabricksSession.
    
    Using tryfirst=True to ensure this runs before parent conftest.
    """
    # Mark that unit tests have been configured to prevent parent conftest from running
    config._unit_tests_configured = True


@pytest.fixture
def mock_spark():
    """Mock SparkSession for unit tests."""
    from unittest.mock import MagicMock
    mock = MagicMock()
    mock.readStream = MagicMock()
    return mock
