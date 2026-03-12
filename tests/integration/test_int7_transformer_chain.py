import pytest
from pyspark.sql import Row
import pyspark.sql.functions as F
import os
import sys
pipeline_framework_path = os.path.join(
    os.path.dirname(__file__), "..", "..", "src", "pipeline_framework"
)
sys.path.insert(0, pipeline_framework_path)
import pytest
from pyspark.sql import Row
from transformer.transformer_factory import create_transformer_pipeline

@pytest.fixture
def integration_config():
    from config.pipeline_config import PipelineConfig
    return PipelineConfig(table="test", loader="merge")

def test_int7_transformer_pipeline_chain(spark, integration_config):
    """
    INT-7: Verifies the Factory correctly builds a TransformerPipeline.
    Checks: TypeCast -> LoadTimestamp -> FieldRedaction.
    """
    # 1. SETUP: Input data with a mix of types and PII
    raw_data = [
        Row(id="100", score="95.5", email="test@example.com", name="John Doe")
    ]
    df = spark.createDataFrame(raw_data)

    # 2. CONFIG: Set up the rules for the transformers in the config object
    integration_config.type_cast_config = {"id": "int", "score": "double"}
    integration_config.redaction_config = [
        {"email": {"condition": None, "redaction_value": "[redacted]"}}
    ]
    
    # 3. ACT: Create the pipeline using your factory
    # Note: We use the exact strings from your transformer_map
    transformer_list = ["type_cast", "load_timestamp", "redaction"]
    pipeline = create_transformer_pipeline(transformer_list, integration_config)
    
    # Run the entire chain
    transform_func = pipeline.transform()
    final_df = transform_func(df)
    result = final_df.collect()[0]

    # 4. ASSERT: Verify the chain was successful
    # Check TypeCast
    assert isinstance(result["id"], int), f"Expected int, got {type(result['id'])}"
    assert result["score"] == 95.5
    
    # Check LoadTimestamp (The 'Middleman')
    assert "load_ts" in final_df.columns, "load_timestamp transformer failed to add column"
    
    # Check Redaction (The 'Final' step)
    assert result["email"] == "[redacted]", "Redaction failed to mask the email"
    
    # Check Persistence: Ensure 'name' wasn't dropped by any station
    assert result["name"] == "John Doe"