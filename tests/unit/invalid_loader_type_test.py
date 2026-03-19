import os
import sys

import pytest

pipeline_framework_path = os.path.join(
    os.path.dirname(__file__), "..", "..", "src", "pipeline_framework"
)
sys.path.insert(0, pipeline_framework_path)
from loader.loader_factory import create_pipeline_loader

# Import the actual class
from pipeline_framework.config.pipeline_config import PipelineConfig


def test_unit_factory_invalid_loader_type():
    """
    Ensures that an unsupported loader type causes a LOUD failure.
    """
    # Create a local instance instead of using a fixture
    config = PipelineConfig(table="test", loader="invalid_type_name")

    with pytest.raises(ValueError, match="Loader type 'invalid_type_name' not found"):
        create_pipeline_loader(config)
