"""This file configures pytest."""

try:
    import pytest
    from databricks.connect import DatabricksSession
    from pyspark.sql import SparkSession
except ImportError as err:
    raise ImportError(
        "Test dependencies not found.\n\nRun tests using 'uv run pytest'. See http://docs.astral.sh/uv to learn more about uv."
    ) from err


@pytest.fixture(scope="session")
def spark() -> SparkSession:
    """Creates a remote Spark session using Databricks Connect."""
    # This will now automatically use your serverless configuration
    # from the .env file.
    return DatabricksSession.builder.getOrCreate()
