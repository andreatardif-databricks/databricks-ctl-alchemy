import os
import sys

import pytest
from pyspark.sql import Row

# 1. SETUP PATHS
pipeline_framework_path = os.path.join(
    os.path.dirname(__file__), "..", "..", "src", "pipeline_framework"
)
sys.path.insert(0, pipeline_framework_path)

from config.pipeline_config import PipelineConfig
from transformer.transformers.field_redaction_transformer import (
    FieldRedactionTransformer,
)
from transformer.transformers.vrd_transformer import VRDTransformer


@pytest.fixture
def integration_config():
    """Base config for privacy testing."""
    return PipelineConfig(table="privacy_test_table", loader="merge")


def test_int2_privacy_pipeline_complete(spark, integration_config):
    """
    INT-2: VRD Filter + Redaction Privacy Pipeline.
    Verifies that sensitive rows are removed and PII is masked for remaining data.
    """
    #  INPUT DATA ---
    # ID 1: Standard row - Should stay, but email should be redacted.
    # ID 2: Mental Health row - Should be DELETED by VRD.
    # ID 3: Standard row - Should stay, email preserved (if condition is false).
    data = [
        Row(
            id=1,
            comment="General info",
            email="user1@test.com",
            vrd_flag="N",
            redact_me=True,
        ),
        Row(
            id=2,
            comment="Sensitive MH Topic",
            email="user2@test.com",
            vrd_flag="Y",
            redact_me=False,
        ),
        Row(
            id=3,
            comment="Billing query",
            email="user3@test.com",
            vrd_flag="N",
            redact_me=False,
        ),
    ]
    df = spark.createDataFrame(data)

    #  VRD FILTER CONFIGURATION ---
    # Requirement: Remove rows where vrd_flag is 'Y'
    integration_config.vrd_filter_config = [{"condition": "F.col('vrd_flag') == 'Y'"}]
    vrd_transformer = VRDTransformer(config=integration_config)

    # REDACTION CONFIGURATION ---
    # Requirement: Redact email if redact_me is True
    integration_config.redaction_config = [
        {
            "email": {
                "condition": "F.col('redact_me') == True",
                "redaction_value": "[REDACTED]",
            }
        }
    ]
    redaction_transformer = FieldRedactionTransformer(config=integration_config)

    #  EXECUTION (The Privacy Chain) ---
    # Chain: Input -> VRD (Drop) -> Redaction (Mask)
    # We use _transform to bypass any external pipeline wrappers for direct logic testing
    filtered_df = vrd_transformer._transform(df)
    final_df = redaction_transformer._transform(filtered_df)

    #  ASSERTIONS ---
    results = sorted(final_df.collect(), key=lambda x: x.id)

    # A. Check VRD Filter (Row Removal)
    # Total rows should be 2 (ID 2 should be gone)
    assert len(results) == 2, "P0 FAILURE: VRD Filter failed to remove sensitive row!"
    assert not any(r.id == 2 for r in results), (
        "P0 FAILURE: Sensitive row ID 2 still exists!"
    )

    # B. Check Redaction (Masking)
    row_1 = next(r for r in results if r.id == 1)
    row_3 = next(r for r in results if r.id == 3)

    # Row 1: Condition was True -> Should be REDACTED
    assert row_1.email == "[REDACTED]", (
        f"P0 FAILURE: Email not masked! Got: {row_1.email}"
    )

    # Row 3: Condition was False -> Should be ORIGINAL
    assert row_3.email == "user3@test.com", (
        "Data Integrity Failure: Good data was incorrectly redacted"
    )

    # C. Check for eval() stability
    # If the redactor hit an exception, it would populate error_details instead of crashing.
    # We verify no 'REDACTION_CONFIG_ERROR' exists in the metadata.
    if "error_details" in final_df.columns:
        for row in results:
            if row.error_details:
                assert not any(
                    e.error_code == "REDACTION_CONFIG_ERROR" for e in row.error_details
                ), f"Namespace Error detected in Row {row.id}: {row.error_details}"

    print("\nINT-2 Success: Privacy pipeline (VRD + Redaction) verified.")
