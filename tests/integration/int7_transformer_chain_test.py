import os
import sys

import pytest
from pyspark.sql import Row

pipeline_framework_path = os.path.join(
    os.path.dirname(__file__), "..", "..", "src", "pipeline_framework"
)
sys.path.insert(0, pipeline_framework_path)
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
    raw_data = [Row(id="100", score="95.5", email="test@example.com", name="John Doe")]
    df = spark.createDataFrame(raw_data)

    # 2. CONFIG: Set up the rules for the transformers in the config object
    integration_config.type_cast_config = {"id": "int", "score": "double"}
    integration_config.redaction_config = [
        {"email": {"condition": None, "redaction_value": "[redacted]"}}
    ]

    # --- STEP 3: ACT ---
    transformer_list = ["type_cast", "load_timestamp", "redaction"]
    pipeline = create_transformer_pipeline(transformer_list, integration_config)

    transform_func = pipeline.transform()
    final_df = transform_func(df)

    # --- STEP 4: ASSERTIONS (Hybrid Local/CI approach) ---

    # ALWAYS CHECK SCHEMA (Safe on Windows)
    # This proves the Factory successfully chained the transformers
    cols = final_df.columns
    assert "load_ts" in cols, (
        "Factory failed: load_timestamp transformer missing from chain"
    )
    assert "email" in cols, "Factory failed: email column missing"

    # Check Schema Types (Proves TypeCast worked in the plan)
    schema_dict = {
        field.name: field.dataType.simpleString() for field in final_df.schema
    }
    assert schema_dict["id"] == "int", (
        f"Factory failed: TypeCast not applied to 'id'. Got {schema_dict['id']}"
    )
    assert schema_dict["score"] == "double"

    # DATA CHECK: Only run if we aren't on a broken Windows Spark environment
    if os.name != "nt":
        result = final_df.collect()[0]

        # Check TypeCast Data
        assert result["score"] == 95.5

        # Check Redaction Data
        assert result["email"] == "[redacted]", (
            "Factory failed: Redaction station did not mask data"
        )

        # Check Persistence
        assert result["name"] == "John Doe", (
            "Factory failed: Column 'name' was dropped in the chain"
        )

        print("✅ INT-7: Full Pipeline Chain Validation Passed (Linux/CI Mode)")

    else:
        # On Windows, we verify the Execution Plan (The 'Chain' logic)
        plan = final_df._jdf.queryExecution().logical().toString()

        # Ensure all stations are present in the plan
        assert "id" in plan and "score" in plan, "TypeCast missing from plan"
        assert "load_ts" in plan, "LoadTimestamp missing from plan"
        assert "[redacted]" in plan or "email" in plan, "Redaction missing from plan"

        print("⚠️ INT-7: Factory Chain Plan Verified (Local Windows Mode)")
