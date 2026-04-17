"""
Unit tests for VRD transformer eval() safety
Demonstrates that restricted eval is safer while maintaining full functionality
"""

# ruff: noqa: S101, E402, S307
import os
import sys

import pyspark.sql.functions as F
import pytest
from pyspark.sql import SparkSession

# Add pipeline_framework to path for imports
pipeline_framework_path = os.path.join(
    os.path.dirname(__file__), "..", "..", "src", "pipeline_framework"
)
sys.path.insert(0, pipeline_framework_path)

from config.pipeline_config import PipelineConfig
from transformer.transformers.field_redaction_transformer import (
    FieldRedactionTransformer,
)
from transformer.transformers.vrd_transformer import VRDTransformer


def test_restricted_eval_blocks_dangerous_code():
    """Demonstrate that restricted eval() blocks dangerous operations"""
    dangerous_expressions = [
        "__import__('os').system('echo vulnerable')",
        "open('/etc/passwd', 'r')",
        "import sys",
    ]

    for expr in dangerous_expressions:
        with pytest.raises((NameError, SyntaxError)):
            # Restricted eval with empty builtins - SAFE!
            eval(expr, {"__builtins__": {}}, {"F": F})


def test_restricted_eval_allows_pyspark_operations(spark: SparkSession):
    """Demonstrate that restricted eval() works for PySpark operations"""
    data = [
        ("user_1", "test@example.com", 25),
        ("vrd_delete", "delete@example.com", 35),
    ]
    df = spark.createDataFrame(data, ["user_id", "email", "age"])

    # Test PySpark expression with RESTRICTED eval
    expr = "F.col('user_id') == F.lit('vrd_delete')"
    condition = eval(expr, {"__builtins__": {}}, {"F": F, "df": df})
    result_df = df.filter(~condition)

    assert result_df.count() == 1
    assert result_df.collect()[0].user_id == "user_1"


def test_vrd_transformer_with_restricted_eval(spark: SparkSession):
    """
    Test VRDTransformer with restricted eval - ensures it's both functional and safe
    """
    data = [("user_1", 25), ("vrd_delete", 30)]
    df = spark.createDataFrame(data, ["user_id", "age"])

    # Test 1: Valid filter works correctly
    filter_config = [{"user_id": "F.col('user_id') == F.lit('vrd_delete')"}]
    config = PipelineConfig(
        table="test_table",
        primary_keys=["user_id"],
    )
    # Set vrd filters on the PipelineConfig directly
    config.vrd_filter_config = filter_config
    transformer = VRDTransformer(config)
    result_df = transformer._transform(df)

    assert result_df.count() == 1
    assert result_df.collect()[0].user_id == "user_1"

    # Test 2: Dangerous code is blocked
    dangerous_filter_config = [
        {"user_id": "__import__('os').system('echo vulnerable')"}
    ]
    dangerous_config = PipelineConfig(
        table="test_table",
        primary_keys=["user_id"],
    )
    dangerous_config.vrd_filter_config = dangerous_filter_config
    dangerous_transformer = VRDTransformer(dangerous_config)

    with pytest.raises(NameError):
        dangerous_transformer._transform(df)


# ── P0: Behavioral contrast – VRD propagates, FieldRedaction absorbs ──────────


def test_field_redaction_transformer_absorbs_eval_error(spark: SparkSession):
    """
    FieldRedactionTransformer catches eval() errors and records them in
    error_details rather than propagating.  This contrasts with VRDTransformer,
    which lets the exception escape.
    """
    df = spark.createDataFrame([("alice", "alice@example.com")], ["name", "email"])
    # Seed the error_details column expected by append_errors helper
    df = df.withColumn(
        "error_details",
        F.lit(None).cast(
            "array<struct<error_code:string,transformer:string,field:string,"
            "error_message:string,exception:string,timestamp:string>>"
        ),
    )

    bad_config = PipelineConfig(table="t", reader="json", loader="append")
    bad_config.redaction_config = [
        {
            "email": {
                "condition": "__import__('os').system('id')",
                "redaction_value": "[REDACTED]",
            }
        }
    ]

    transformer = FieldRedactionTransformer(bad_config, enable_logging=False)
    # Should NOT raise – error is absorbed and recorded
    result = transformer._transform(df)
    assert result is not None


def test_vrd_transformer_propagates_eval_error(spark: SparkSession):
    """
    VRDTransformer does NOT catch eval() errors; the exception propagates.
    This is an existing known behavioral gap documented in the QA plan.
    Tests lock in current behaviour so any fix is a deliberate change.
    """
    df = spark.createDataFrame([("alice",)], ["name"])
    config = PipelineConfig(table="t", reader="json", loader="append")
    config.vrd_filter_config = [{"name": "__import__('os').getcwd()"}]

    transformer = VRDTransformer(config, enable_logging=False)
    with pytest.raises((NameError, Exception)):
        transformer._transform(df)
