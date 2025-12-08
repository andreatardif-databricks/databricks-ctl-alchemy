"""This file configures pytest."""

import os

try:
    import pytest
    from databricks.connect import DatabricksSession
    from pyspark.sql import SparkSession
    from pyspark.sql.types import StringType, StructField, StructType
except ImportError as err:
    raise ImportError(
        "Test dependencies not found.\n\nRun tests using 'uv run pytest'. See http://docs.astral.sh/uv to learn more about uv."
    ) from err


@pytest.fixture(scope="session")
def spark() -> SparkSession:
    """Creates a remote Spark session using Databricks Connect.

    Configure authentication via environment variables:
    - DATABRICKS_CONFIG_PROFILE: Profile name from ~/.databrickscfg
    - DATABRICKS_SERVERLESS_COMPUTE_ID: Set to 'auto' for serverless or cluster ID
    """
    profile = os.getenv("DATABRICKS_CONFIG_PROFILE")
    serverless = os.getenv("DATABRICKS_SERVERLESS_COMPUTE_ID")

    if not profile:
        raise ValueError(
            "DATABRICKS_CONFIG_PROFILE environment variable must be set. "
            "Set it in .env or export it before running tests."
        )

    builder = DatabricksSession.builder

    # Use serverless compute for tests if configured
    if serverless == "auto":
        builder = builder.serverless(True)
    elif serverless:
        builder = builder.clusterId(serverless)

    return builder.getOrCreate()


@pytest.fixture
def sample_scrubber_dataframe(spark: SparkSession):
    """Creates a sample DataFrame for scrubber transformer tests with PII data."""
    schema = StructType(
        [
            StructField("id", StringType(), True),
            StructField("message", StringType(), True),
            StructField("comments", StringType(), True),
            StructField("notes", StringType(), True),
        ]
    )
    data = [
        ("1", "Hello John Doe", "Contact Jane Smith", "Call Bob Wilson"),
        ("2", "Message to Alice Brown", "Email Charlie Davis", "Note for Eve Taylor"),
        ("3", "Hi Michael Johnson", "See Grace Lee", "Talk to Henry Martinez"),
    ]
    return spark.createDataFrame(data, schema=schema)
