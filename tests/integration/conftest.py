import os
import sys
from unittest.mock import MagicMock

mock_dp = MagicMock()
sys.modules["pyspark.pipelines"] = mock_dp

# --- SETUP PATHS ---
pipeline_framework_path = os.path.normpath(
    os.path.join(os.path.dirname(__file__), "..", "..", "src")
)
if pipeline_framework_path not in sys.path:
    sys.path.insert(0, pipeline_framework_path)

import pytest


@pytest.fixture(scope="session")
def mock_dlt():
    """
    Returns the global mock object so tests can verify calls.
    The mock is already applied at the top of this file.
    """
    return mock_dp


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
