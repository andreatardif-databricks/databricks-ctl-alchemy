"""Deployment Health Smoke Tests
================================
Verifies that DLT pipelines are registered and healthy in the Databricks
workspace after a bundle deploy. Uses the Databricks SDK directly — no
Spark session required.

Only chimera pipelines are validated here because alchemer and salesforce
pipelines are currently commented out in databricks.yml (WIP status).
"""

import pytest
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.pipelines import GetPipelineResponseHealth, PipelineState

pytestmark = pytest.mark.smoke

# Pipeline base names as defined in pipelines/chimera/pipelines.yml.
# Databricks prepends the environment name_prefix (e.g. '[stage]') at deploy time.
_CHIMERA_PIPELINE_NAMES = [
    "chimeradb-bronze-dlt-pipeline",
    "chimeradb-silver-dlt-pipeline",
]


def _expected_pipeline_names(bundle_env: str) -> set[str]:
    """Build the full pipeline names as they appear in the workspace.

    Matches the name_prefix preset in environments/{env}.yml:
        name_prefix: '[stage]' -> '[stage] chimeradb-bronze-dlt-pipeline'
    """
    prefix = f"[{bundle_env}]"
    return {f"{prefix}{name}" for name in _CHIMERA_PIPELINE_NAMES}


class TestDeploymentHealth:
    def test_all_dlt_pipelines_exist(
        self, workspace_client: WorkspaceClient, bundle_env: str
    ):
        """All deployed DLT pipelines are registered in the Databricks workspace."""
        expected = _expected_pipeline_names(bundle_env)

        found = {
            p.name
            for p in workspace_client.pipelines.list_pipelines()
            if p.name in expected
        }

        missing = expected - found
        assert not missing, (
            f"DLT pipelines not found in workspace after deploy: {missing}\n"
            f"Expected names: {expected}"
        )

    def test_no_pipelines_in_error_state(
        self, workspace_client: WorkspaceClient, bundle_env: str
    ):
        """No deployed DLT pipelines are in FAILED or UNHEALTHY state."""
        expected = _expected_pipeline_names(bundle_env)
        failures = []

        for pipeline in workspace_client.pipelines.list_pipelines():
            if pipeline.name not in expected:
                continue

            detail = workspace_client.pipelines.get(pipeline_id=pipeline.pipeline_id)

            if detail.state == PipelineState.FAILED:
                failures.append(
                    f"{pipeline.name}: state=FAILED (health={detail.health})"
                )
            elif detail.health == GetPipelineResponseHealth.UNHEALTHY:
                failures.append(
                    f"{pipeline.name}: health=UNHEALTHY (state={detail.state})"
                )

        assert not failures, "Pipelines in error state post-deploy:\n" + "\n".join(
            failures
        )
