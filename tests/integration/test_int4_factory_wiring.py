import pytest
from unittest.mock import MagicMock, patch
import sys
import os
pipeline_framework_path = os.path.join(
    os.path.dirname(__file__), "..", "..", "src", "pipeline_framework"
)
sys.path.insert(0, pipeline_framework_path)

@pytest.fixture
def integration_config():
    from config.pipeline_config import PipelineConfig
    return PipelineConfig(table="test", loader="merge")

# Mock DLT to allow local object construction
mock_dp = MagicMock()
with patch.dict(sys.modules, {"pyspark.pipelines": mock_dp}):
    from loader.loader_factory import create_pipeline_loader
    from loader.loaders.merge_loader import MergeLoader
    from loader.loaders.append_loader import AppendLoader

import copy # <--- Add this import at the top

def test_int4_full_pipeline_object_construction(spark, integration_config):
    """
    INT-4: Verifies that both Bronze (Append) and Silver (Merge) 
    loaders can be constructed from the same base configuration.
    """
    
    # --- 1. CONSTRUCT BRONZE LAYER ---
    integration_config.loader = "append"
    integration_config.metadata = {"layer": "bronze"}
    
    # Create the loader using a COPY of the config
    bronze_loader = create_pipeline_loader(copy.deepcopy(integration_config))
    
    # --- 2. CONSTRUCT SILVER LAYER ---
    # Now we change the original config for the next layer
    integration_config.loader = "merge"
    integration_config.metadata = {"layer": "silver"}
    integration_config.primary_keys = ["id"]
    
    # Create the second loader using a COPY
    silver_loader = create_pipeline_loader(copy.deepcopy(integration_config))
    
    # --- 3. VERIFY INDEPENDENCE ---
    # Now this assertion will pass because bronze_loader has its own private copy!
    assert bronze_loader.config.loader == "append"
    assert silver_loader.config.loader == "merge"
    
def test_int4_factory_invalid_loader_type(integration_config):
    """
    Ensures that an unsupported loader type causes a LOUD failure.
    """
    integration_config.loader = "invalid_type_name"
    
    with pytest.raises(ValueError, match="Loader type 'invalid_type_name' not found"):
        create_pipeline_loader(integration_config)