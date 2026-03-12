import pytest
import os
from unittest.mock import MagicMock, patch
import sys
pipeline_framework_path = os.path.join(
    os.path.dirname(__file__), "..", "..", "src", "pipeline_framework"
)
sys.path.insert(0, pipeline_framework_path)


@pytest.fixture
def integration_config():
    from config.pipeline_config import PipelineConfig
    return PipelineConfig(table="test", loader="merge")


# 1. MOCK THE DLT BOUNDARY
# We MUST mock 'pyspark.pipelines' because it only exists in Databricks
mock_dp = MagicMock()
with patch.dict(sys.modules, {"pyspark.pipelines": mock_dp}):
    from loader.loader_factory import create_pipeline_loader
    from loader.loaders.merge_loader import MergeLoader
    from loader.loaders.append_loader import AppendLoader
    from loader.streaming_table_builder import StreamingTableBuilder

def test_append_loader_contract(spark, integration_config):
    """
    Requirement: AppendLoader calls build_append_flow() 
    and does NOT register a CDC flow.
    """
    integration_config.loader = "append"
    # Append doesn't require primary keys - this is what the ticket means
    integration_config.primary_keys = [] 
    
    loader = create_pipeline_loader(integration_config)
    
    # Reset mock to clear any calls from factory/init
    mock_dp.reset_mock()
    
    # ACT
    loader.build_and_register(reader=MagicMock(), transformer=None)
    
    # ASSERT
    # AppendLoader calls register_streaming_table (dp.create_streaming_table)
    # and build_append_flow (dp.append_flow)
    assert mock_dp.create_streaming_table.called
    assert mock_dp.append_flow.called
    
    # Ensure CDC was NEVER called
    assert not mock_dp.create_auto_cdc_flow.called

def test_merge_loader_contract_and_fallback(spark, integration_config):
    """
    Requirement: MergeLoader calls cdc_flow, streaming_table, and view.
    Requirement: Verify fallback to 'load_ts' when sequence_by is None/Empty.
    """
    integration_config.loader = "merge"
    integration_config.primary_keys = ["id"]  # Simulate primary keys provided
    integration_config.sequence_by = [] # Simulate missing config
    
    loader = create_pipeline_loader(integration_config)
    
    mock_dp.reset_mock()
    
    # ACT
    loader.build_and_register(reader=MagicMock(), transformer=None)
    
    # ASSERT: Check DLT registrations
    assert mock_dp.create_streaming_table.called
    assert mock_dp.view.called
    
    # ASSERT: The 'Hard' Requirement - Fallback to load_ts
    # We look at the calls to create_auto_cdc_flow
    args, kwargs = mock_dp.create_auto_cdc_flow.call_args
    
    # In your StreamingTableBuilder, the 'sequence_by' kwarg passed to dp 
    # should be a Column object pointing to 'load_ts'
    actual_seq_col = kwargs.get('sequence_by')
    assert str(actual_seq_col) == "Column<'load_ts'>" or "load_ts" in str(actual_seq_col), \
        f"CDC Flow did not fallback to load_ts! Got: {actual_seq_col}"