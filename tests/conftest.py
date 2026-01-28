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


def _get_workspace_name() -> str:
    """Dynamically determine the workspace name for volume paths.

    Returns workspace name (e.g., 'dev', 'external_contractors_v4c') based on:
    1. DATABRICKS_WORKSPACE environment variable (explicit override)
    2. DATABRICKS_CONFIG_PROFILE environment variable (e.g., 'ctl-dev' -> 'dev')
    3. Default to 'dev'
    """
    # Explicit workspace override
    workspace = os.getenv("DATABRICKS_WORKSPACE")
    if workspace:
        return workspace

    # Derive from profile name
    profile = os.getenv("DATABRICKS_CONFIG_PROFILE")
    if profile:
        # Remove 'ctl-' prefix if present
        if profile.startswith("ctl-"):
            workspace = profile[4:]  # Remove 'ctl-' prefix
            # Map common profile names to workspace names
            if workspace == "external-contractors":
                return "external_contractors_v4c"
            return workspace.replace("-", "_")
        # For profiles without 'ctl-' prefix, replace hyphens with underscores
        return profile.replace("-", "_")

    # Default to dev workspace
    return "dev"


custom_libraries = ["phonenumbers"]
# These are the libraries which are to be installed on the remote cluster.
# "Enhanced Python UDFs in Unity Catalog" feature enablement is required.
# This allows Python UDFs to incorporate custom libraries beyond the base environment, unit tests can now be executed directly on serverless compute.

# Dynamically construct the project packages path based on workspace
workspace_name = _get_workspace_name()
project_packages = [
    f"/Volumes/ctl_{workspace_name}_silver/chimeradb/external_libraries/alchemy-0.0.1-py3-none-any.whl"
]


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
