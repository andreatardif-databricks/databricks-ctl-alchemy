import os
import sys
from unittest.mock import MagicMock, patch

# --- MOCKING ---
mock_dp = MagicMock()
sys.modules["pyspark.pipelines"] = mock_dp

# --- SETUP PATHS ---
current_dir = os.path.dirname(os.path.abspath(__file__))
project_root = os.path.abspath(os.path.join(current_dir, "..", ".."))
src_path = os.path.join(project_root, "src")
framework_path = os.path.join(src_path, "pipeline_framework")


# 3. Add them to sys.path
for path in [src_path, framework_path]:
    if path not in sys.path:
        sys.path.insert(0, path)

import pytest


@pytest.fixture(scope="session")
def mock_dlt():
    """
    Returns the global mock object so tests can verify calls.
    The mock is already applied at the top of this file.
    """
    return mock_dp


@pytest.fixture(autouse=True)
def _mock_monitoring_client():
    """Prevent MonitoringClient from connecting to real secret stores during tests."""
    with patch(
        "utils.monitoring.monitoring_client.MonitoringClient.from_secret_scope",
        return_value=MagicMock(),
    ):
        yield


@pytest.fixture
def integration_config():
    """Provides a basic PipelineConfig object for integration tests."""
    from pipeline_framework.config.pipeline_config import PipelineConfig

    return PipelineConfig(table="test_table", loader="merge")


@pytest.fixture
def tmp_yaml(tmp_path):
    def _write(content: str) -> str:
        p = tmp_path / "pipeline.yml"
        p.write_text(content)
        return str(p)

    return _write
