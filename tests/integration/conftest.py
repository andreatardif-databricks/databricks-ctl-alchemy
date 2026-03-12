import os
import sys
from unittest.mock import MagicMock, patch

import pytest

# Set these BEFORE SparkSession is created

# Optional: Helpful for Windows Spark stability
os.environ["OBJC_DISABLE_INITIALIZE_FOR_FORK_SAFETY"] = "YES"
# --- FIX: Pathing for Imports ---
# This ensures 'import config' and 'import transformer' work locally
current_dir = os.path.dirname(__file__)
pipeline_framework_path = os.path.abspath(
    os.path.join(current_dir, "..", "..", "src", "pipeline_framework")
)
if pipeline_framework_path not in sys.path:
    sys.path.insert(0, pipeline_framework_path)

from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark():
    """Requirement: Local Spark session - no live Databricks cluster required."""
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    spark = (
        SparkSession.builder.master("local[1]")
        .appName("alchemy-integration-tests")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.execution.pyspark.udf.faulthandler.enabled", "true")
        .config("spark.python.worker.faulthandler.enabled", "true")
        .config("spark.python.worker.reuse", "false")
        .config("spark.pyspark.python", sys.executable)
        .config("spark.pyspark.driver.python", sys.executable)
        .getOrCreate()
    )
    yield spark
    spark.stop()


@pytest.fixture(autouse=True)
def mock_dlt():
    """Requirement: Mock DLT decorators (pyspark.pipelines)."""
    mock = MagicMock()
    with patch.dict(sys.modules, {"pyspark.pipelines": mock}):
        yield mock


@pytest.fixture
def integration_config():
    """Base config for integration testing."""
    from config.pipeline_config import PipelineConfig

    return PipelineConfig(table="test_table", loader="merge")
