"""This file configures pytest."""

import os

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
def sample_privateai_batch_response():
    """Sample Private AI batch response with phone and age entities."""
    return [
        {
            "processed_text": "Call me at [PHONE_NUMBER]. I am [AGE] years old.",
            "entities": [
                {
                    "best_label": "PHONE_NUMBER",
                    "text": "5551234567",
                    "start": 11,
                    "end": 21,
                },
                {"best_label": "AGE", "text": "25", "start": 29, "end": 31},
            ],
        },
        {
            "processed_text": "Email me at [PHONE_NUMBER], age [AGE].",
            "entities": [
                {
                    "best_label": "PHONE_NUMBER",
                    "text": "user@example.com",
                    "start": 12,
                    "end": 28,
                },
                {"best_label": "AGE", "text": "30", "start": 34, "end": 36},
            ],
        },
    ]
