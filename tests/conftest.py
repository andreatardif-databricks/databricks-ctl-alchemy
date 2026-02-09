"""This file configures pytest."""

import os

# Try to import test dependencies
# If not available, tests that don't use the spark fixture can still run
try:
    import pytest
except ImportError as err:
    raise ImportError(
        "pytest not found.\n\nRun tests using 'uv run pytest'. See http://docs.astral.sh/uv to learn more about uv."
    ) from err

# Databricks dependencies are optional - only needed for tests using the spark fixture
try:
    from databricks.connect import DatabricksEnv, DatabricksSession
    from pyspark.sql import SparkSession
    DATABRICKS_AVAILABLE = True
except ImportError:
    DATABRICKS_AVAILABLE = False
    # Don't fail here - only fail when spark fixture is actually used


def _get_catalog_and_env() -> tuple[str, str]:
    """Parse environment into (catalog_prefix, bundle_env) for Volume paths.

    Parses {client}-{env} pattern from environment variables to construct
    Volume paths like: /Volumes/{catalog_prefix}_{bundle_env}_silver/...

    Examples:
    - ctl-dev -> (ctl, dev)
    - ctl-prod -> (ctl, prod)
    - ctl-stage -> (ctl, stg)
    - ctl-external-contractors -> (ctl, external_contractors_v4c)
    - tai-prod -> (tai, prod)

    Resolution order:
    1. DATABRICKS_WORKSPACE environment variable
    2. DATABRICKS_CONFIG_PROFILE environment variable
    3. Default to (ctl, dev)
    """
    # Special mappings where env name != bundle_env
    ENV_MAPPINGS = {
        "external-contractors": "external_contractors_v4c",
        "stage": "stg",
    }

    env_name = (
        os.getenv("DATABRICKS_WORKSPACE")
        or os.getenv("DATABRICKS_CONFIG_PROFILE")
        or "ctl-dev"
    )

    # Parse {client}-{env} pattern
    if "-" in env_name:
        parts = env_name.split("-", 1)  # Split on first hyphen only
        catalog_prefix = parts[0]
        env_part = parts[1]

        # Apply special mappings, otherwise convert hyphens to underscores
        bundle_env = ENV_MAPPINGS.get(env_part, env_part.replace("-", "_"))
        return (catalog_prefix, bundle_env)

    # Fallback for values without hyphen (assume it's already a bundle_env)
    return ("ctl", env_name.replace("-", "_"))


custom_libraries = ["phonenumbers"]
# These are the libraries which are to be installed on the remote cluster.
# "Enhanced Python UDFs in Unity Catalog" feature enablement is required.
# This allows Python UDFs to incorporate custom libraries beyond the base environment, unit tests can now be executed directly on serverless compute.

# Dynamically construct the project packages path based on workspace
catalog_prefix, bundle_env = _get_catalog_and_env()
project_packages = [
    f"/Volumes/{catalog_prefix}_{bundle_env}_silver/chimeradb/external_libraries/alchemy-0.0.1-py3-none-any.whl"
]


@pytest.fixture(scope="session")
def spark():
    """Creates a remote Spark session using Databricks Connect.

    Configure authentication via environment variables (choose one method):

    Method 1 - Profile-based (local development):
    - DATABRICKS_CONFIG_PROFILE: Profile name from ~/.databrickscfg
    - DATABRICKS_SERVERLESS_COMPUTE_ID: Set to 'auto' for serverless or cluster ID

    Method 2 - Direct credentials (CI/CD):
    - DATABRICKS_HOST: Databricks workspace URL
    - DATABRICKS_TOKEN: Databricks access token
    - DATABRICKS_SERVERLESS_COMPUTE_ID: Set to 'auto' for serverless
    
    Note: This fixture requires databricks-connect. If not available, use a local
    Spark session by defining a spark fixture in your test file.
    """
    if not DATABRICKS_AVAILABLE:
        pytest.skip(
            "Databricks Connect not available. Install with: uv sync\n"
            "Or define your own spark fixture for tests that use local Spark."
        )
    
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
