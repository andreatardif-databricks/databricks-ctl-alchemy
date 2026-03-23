"""Pytest configuration for smoke tests.

Provides workspace-aware fixtures for running post-deploy smoke tests
against a live Databricks environment.

The `spark` fixture (DatabricksConnect session) is inherited from tests/conftest.py.
"""

import os

import pytest
from databricks.sdk import WorkspaceClient

# Special environment name mappings (matches logic in tests/conftest.py)
_ENV_MAPPINGS = {
    "external-contractors": "external_contractors_v4c",
}

# Affiliate suffix per bundle_env (matches tables.conf runtime substitution)
_AFFILIATE_SUFFIX_MAP: dict[str, str] = {
    "stage": "ctl",
    "prod": "ctl",
    "dev": "dedryrun",
    "external_contractors_v4c": "ctl",
}


def _parse_workspace_env() -> tuple[str, str]:
    """Parse DATABRICKS_WORKSPACE into (catalog_prefix, bundle_env).

    Mirrors the logic in tests/conftest.py so smoke tests resolve catalogs
    the same way as unit tests.
    """
    env_name = (
        os.getenv("DATABRICKS_WORKSPACE")
        or os.getenv("DATABRICKS_CONFIG_PROFILE")
        or "ctl-dev"
    )

    if "-" in env_name:
        parts = env_name.split("-", 1)
        catalog_prefix = parts[0]
        env_part = parts[1]
        bundle_env = _ENV_MAPPINGS.get(env_part, env_part.replace("-", "_"))
        return (catalog_prefix, bundle_env)

    return ("ctl", env_name.replace("-", "_"))


@pytest.fixture(scope="session")
def catalog_prefix() -> str:
    """The catalog prefix for the target environment (e.g. 'ctl')."""
    prefix, _ = _parse_workspace_env()
    return prefix


@pytest.fixture(scope="session")
def bundle_env() -> str:
    """The bundle environment name (e.g. 'stage', 'dev', 'prod')."""
    _, env = _parse_workspace_env()
    return env


@pytest.fixture(scope="session")
def affiliate_suffix(bundle_env: str) -> str:
    """The affiliate suffix used in CDC table names (e.g. 'ctl' for stage/prod)."""
    return _AFFILIATE_SUFFIX_MAP.get(bundle_env, "ctl")


@pytest.fixture(scope="session")
def workspace_client() -> WorkspaceClient:
    """Databricks SDK WorkspaceClient for deployment health checks.

    Authenticates using the same credentials as the Spark session:
    - CI/CD: DATABRICKS_HOST + DATABRICKS_TOKEN
    - Local:  DATABRICKS_CONFIG_PROFILE
    """
    host = os.getenv("DATABRICKS_HOST")
    token = os.getenv("DATABRICKS_TOKEN")
    profile = os.getenv("DATABRICKS_CONFIG_PROFILE") or os.getenv(
        "DATABRICKS_WORKSPACE"
    )

    if host and token:
        return WorkspaceClient(host=host, token=token)
    elif profile:
        return WorkspaceClient(profile=profile)
    else:
        raise ValueError(
            "Databricks authentication not configured. Set either:\n"
            "  - DATABRICKS_CONFIG_PROFILE (for local development), or\n"
            "  - DATABRICKS_HOST and DATABRICKS_TOKEN (for CI/CD)"
        )
