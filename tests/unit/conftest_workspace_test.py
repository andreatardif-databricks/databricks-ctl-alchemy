"""Unit tests for workspace name resolution in conftest.py."""

import os

# Import the function from conftest - we need to import it this way
# since conftest.py is in the parent directory
import sys
from pathlib import Path
from unittest.mock import patch

# Add the tests directory to the path to import from conftest
tests_dir = Path(__file__).parent.parent
sys.path.insert(0, str(tests_dir))

from conftest import _get_workspace_name


class TestWorkspaceNameResolution:
    """Test the dynamic workspace name resolution logic."""

    def test_explicit_workspace_override(self):
        """Test that DATABRICKS_WORKSPACE env var takes precedence."""
        with patch.dict(
            os.environ,
            {
                "DATABRICKS_WORKSPACE": "custom_workspace",
                "DATABRICKS_CONFIG_PROFILE": "ctl-dev",
            },
            clear=False,
        ):
            assert _get_workspace_name() == "custom_workspace"

    def test_profile_ctl_dev(self):
        """Test profile name 'ctl-dev' maps to 'dev'."""
        with patch.dict(
            os.environ,
            {"DATABRICKS_CONFIG_PROFILE": "ctl-dev"},
            clear=True,
        ):
            assert _get_workspace_name() == "dev"

    def test_profile_ctl_external_contractors(self):
        """Test profile name 'ctl-external-contractors' maps to 'external_contractors_v4c'."""
        with patch.dict(
            os.environ,
            {"DATABRICKS_CONFIG_PROFILE": "ctl-external-contractors"},
            clear=True,
        ):
            assert _get_workspace_name() == "external_contractors_v4c"

    def test_profile_ctl_stage(self):
        """Test profile name 'ctl-stage' maps to 'stage'."""
        with patch.dict(
            os.environ,
            {"DATABRICKS_CONFIG_PROFILE": "ctl-stage"},
            clear=True,
        ):
            assert _get_workspace_name() == "stage"

    def test_profile_ctl_prod(self):
        """Test profile name 'ctl-prod' maps to 'prod'."""
        with patch.dict(
            os.environ,
            {"DATABRICKS_CONFIG_PROFILE": "ctl-prod"},
            clear=True,
        ):
            assert _get_workspace_name() == "prod"

    def test_profile_without_ctl_prefix(self):
        """Test profile name without 'ctl-' prefix."""
        with patch.dict(
            os.environ,
            {"DATABRICKS_CONFIG_PROFILE": "my-custom-profile"},
            clear=True,
        ):
            # Should return with hyphens replaced by underscores
            assert _get_workspace_name() == "my_custom_profile"

    def test_default_to_dev(self):
        """Test default workspace is 'dev' when no env vars are set."""
        with patch.dict(os.environ, {}, clear=True):
            assert _get_workspace_name() == "dev"

    def test_profile_priority_over_default(self):
        """Test that profile takes priority over default."""
        with patch.dict(
            os.environ,
            {"DATABRICKS_CONFIG_PROFILE": "ctl-external-contractors"},
            clear=True,
        ):
            workspace = _get_workspace_name()
            assert workspace != "dev"
            assert workspace == "external_contractors_v4c"

    def test_volume_path_construction_dev(self):
        """Test that volume path is correctly constructed for dev workspace.

        This integration test verifies that the workspace name resolves correctly
        and produces the expected volume path format used in conftest.py.
        """
        with patch.dict(
            os.environ,
            {"DATABRICKS_CONFIG_PROFILE": "ctl-dev"},
            clear=True,
        ):
            workspace = _get_workspace_name()
            volume_path = f"/Volumes/ctl_{workspace}_silver/chimeradb/external_libraries/alchemy-0.0.1-py3-none-any.whl"
            assert (
                volume_path
                == "/Volumes/ctl_dev_silver/chimeradb/external_libraries/alchemy-0.0.1-py3-none-any.whl"
            )

    def test_volume_path_construction_external_contractors(self):
        """Test that volume path is correctly constructed for external contractors workspace.

        This integration test verifies that the workspace name resolves correctly
        and produces the expected volume path format used in conftest.py.
        """
        with patch.dict(
            os.environ,
            {"DATABRICKS_CONFIG_PROFILE": "ctl-external-contractors"},
            clear=True,
        ):
            workspace = _get_workspace_name()
            volume_path = f"/Volumes/ctl_{workspace}_silver/chimeradb/external_libraries/alchemy-0.0.1-py3-none-any.whl"
            assert (
                volume_path
                == "/Volumes/ctl_external_contractors_v4c_silver/chimeradb/external_libraries/alchemy-0.0.1-py3-none-any.whl"
            )
