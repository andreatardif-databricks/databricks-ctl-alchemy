"""This file configures pytest."""

import os

from databricks.connect import DatabricksEnv, DatabricksSession

try:
    import pytest
    from databricks.connect import DatabricksEnv, DatabricksSession
    from pyspark.sql import SparkSession
except ImportError as err:
    raise ImportError(
        "Test dependencies not found.\n\nRun tests using 'uv run pytest'. See http://docs.astral.sh/uv to learn more about uv."
    ) from err

custom_libraries = ["phonenumbers"]
# These are the libraries which are to be installed on the remote cluster.
# "Enhanced Python UDFs in Unity Catalog" feature enablement is required.
# This allows Python UDFs to incorporate custom libraries beyond the base environment, unit tests can now be executed directly on serverless compute.

# project_packages = [
#     "/Volumes/ctl_external_contractors_v4c_silver/chimeradb/external_libraries/alchemy-0.0.1-py3-none-any.whl"
# ]


@pytest.fixture(scope="session")
def spark() -> SparkSession:
    """Creates a remote Spark session using Databricks Connect.

    Configure authentication via environment variables (choose one method):

    Method 1 - Profile-based (local development):
    - DATABRICKS_CONFIG_PROFILE: Profile name from ~/.databrickscfg
    - DATABRICKS_SERVERLESS_COMPUTE_ID: Set to 'auto' for serverless or cluster ID

    Method 2 - Direct credentials (CI/CD):
    - DATABRICKS_HOST: Databricks workspace URL
    - DATABRICKS_TOKEN: Databricks access token
    - DATABRICKS_SERVERLESS_COMPUTE_ID: Set to 'auto' for serverless
    """
    profile = os.getenv("DATABRICKS_CONFIG_PROFILE")
    host = os.getenv("DATABRICKS_HOST")
    token = os.getenv("DATABRICKS_TOKEN")
    serverless = os.getenv("DATABRICKS_SERVERLESS_COMPUTE_ID")

    # Use env var if provided (comma-separated paths)
    project_packages_env = os.getenv("DATABRICKS_PROJECT_PACKAGES") or "dev"
    project_packages = [
        f"/Volumes/ctl_{project_packages_env}_silver/chimeradb/external_libraries/alchemy-0.0.1-py3-none-any.whl"
    ]

    builder = DatabricksSession.builder
    env = (
        DatabricksEnv()
        .withDependencies(custom_libraries)
        .withDependencies(project_packages)
    )

    if host and token:
        # CI/CD: Use direct credentials
        builder = builder.host(host).token(token)
    elif profile:
        # Local: Use profile from ~/.databrickscfg
        builder = builder.profile(profile)
    else:
        raise ValueError(
            "Databricks authentication not configured. Set either:\n"
            "  - DATABRICKS_CONFIG_PROFILE (for local development), or\n"
            "  - DATABRICKS_HOST and DATABRICKS_TOKEN (for CI/CD)"
        )

    # Use serverless compute for tests if configured
    if serverless == "auto":
        builder = builder.serverless(True)
    elif serverless:
        builder = builder.clusterId(serverless)

    return builder.withEnvironment(env).getOrCreate()
