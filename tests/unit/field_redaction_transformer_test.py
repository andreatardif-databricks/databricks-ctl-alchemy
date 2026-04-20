# tests/test_field_redaction_transformer.py
# ruff: noqa: S101, E402
import os
import sys

import pytest
from chispa.dataframe_comparer import assert_df_equality
from chispa.schema_comparer import SchemasNotEqualError
from pyspark.sql import SparkSession
from pyspark.sql.types import LongType, StringType, StructField, StructType

# Add pipeline_framework to path for imports
pipeline_framework_path = os.path.join(
    os.path.dirname(__file__), "..", "..", "src", "pipeline_framework"
)
sys.path.insert(0, pipeline_framework_path)

from loader.base_loader import PipelineConfig
from transformer.transformers.field_redaction_transformer import (
    FieldRedactionTransformer,
)


@pytest.fixture
def sample_config():
    """Create a sample PipelineConfig for testing"""
    return PipelineConfig(
        table="test_table",
        reader="json",
        loader="append",
    )


def test_unconditional_redaction_entire_column(
    spark: SparkSession, sample_config: PipelineConfig
):
    # Attach redaction_config to the existing PipelineConfig
    sample_config.redaction_config = [
        {
            "email": {"condition": None, "redaction_value": "[redacted]"}
        },  # unconditional
    ]
    sample_config.default_redaction_value = "[redacted]"

    df = spark.createDataFrame(
        [
            ("alice@example.com", "US"),
            ("bob@example.com", "IN"),
            (None, "UK"),
        ],
        ["email", "country"],
    )

    tr = FieldRedactionTransformer(config=sample_config, enable_logging=False)
    out = tr._transform(df)

    expected_schema = StructType(
        [
            StructField("email", StringType(), False),
            StructField("country", StringType(), True),
        ]
    )

    expected = spark.createDataFrame(
        [
            ("[redacted]", "US"),
            ("[redacted]", "IN"),
            ("[redacted]", "UK"),
        ],
        expected_schema,
    )

    assert_df_equality(out, expected)


def test_conditional_redaction_with_python_expr(
    spark: SparkSession, sample_config: PipelineConfig
):
    sample_config.redaction_config = [
        {
            "phone": {
                "condition": "F.lower(F.trim(F.col('country')))== 'us'",
                "redaction_value": "[redacted]",
            }
        },
    ]
    sample_config.default_redaction_value = "[redacted]"

    df = spark.createDataFrame(
        [
            ("111-222", "US"),
            ("333-444", "IN"),
            ("555-666", "US"),
        ],
        ["phone", "country"],
    )

    tr = FieldRedactionTransformer(config=sample_config, enable_logging=False)
    out = tr._transform(df)

    expected_schema = StructType(
        [
            StructField("phone", StringType(), True),
            StructField("country", StringType(), True),
        ]
    )

    expected = spark.createDataFrame(
        [
            ("[redacted]", "US"),
            ("333-444", "IN"),
            ("[redacted]", "US"),
        ],
        expected_schema,
    )

    assert_df_equality(out, expected)


def test_multiple_rules_unconditional_and_conditional(
    spark: SparkSession, sample_config: PipelineConfig
):
    sample_config.redaction_config = [
        {
            "email": {"condition": None, "redaction_value": "[redacted]"}
        },  # unconditional
        {
            "message": {
                "condition": "F.lower(F.trim(F.col('message'))).rlike('(?i)secret')",
                "redaction_value": "[redacted]",
            }
        },  # conditional
    ]
    sample_config.default_redaction_value = "[redacted]"

    df = spark.createDataFrame(
        [
            ("this is secret", "alice@example.com", "US"),
            ("public", "bob@example.com", "IN"),
            ("secret", "carol@example.com", "IN"),
        ],
        ["message", "email", "country"],
    )

    tr = FieldRedactionTransformer(config=sample_config, enable_logging=False)
    out = tr._transform(df)

    expected_schema = StructType(
        [
            StructField("message", StringType(), True),
            StructField("email", StringType(), False),
            StructField("country", StringType(), True),
        ]
    )

    expected = spark.createDataFrame(
        [
            ("[redacted]", "[redacted]", "US"),
            ("public", "[redacted]", "IN"),
            ("[redacted]", "[redacted]", "IN"),
        ],
        expected_schema,
    )

    assert_df_equality(out, expected)


def test_unconditional_true_string_is_honored(
    spark: SparkSession, sample_config: PipelineConfig
):
    sample_config.redaction_config = [
        {
            "name": {"condition": "true", "redaction_value": "[redacted]"}
        },  # unconditional via "true" string
    ]
    sample_config.default_redaction_value = "[redacted]"

    df = spark.createDataFrame(
        [
            ("alice", "US"),
            ("bob", "IN"),
        ],
        ["name", "country"],
    )

    tr = FieldRedactionTransformer(config=sample_config, enable_logging=False)
    out = tr._transform(df)

    expected_schema = StructType(
        [
            StructField("name", StringType(), False),
            StructField("country", StringType(), True),
        ]
    )

    expected = spark.createDataFrame(
        [
            ("[redacted]", "US"),
            ("[redacted]", "IN"),
        ],
        expected_schema,
    )

    assert_df_equality(out, expected)


def test_default_redaction_value_for_integer_column(
    spark: SparkSession, sample_config: PipelineConfig
):
    sample_config.redaction_config = [
        {"id": {"condition": "true"}},  # unconditional via "true" string
    ]
    sample_config.default_redaction_value = "[redacted]"

    df = spark.createDataFrame(
        [
            (1123, "US"),
            (4567, "IN"),
        ],
        ["id", "country"],
    )

    tr = FieldRedactionTransformer(config=sample_config, enable_logging=False)
    out = tr._transform(df)

    expected_schema = StructType(
        [
            StructField("id", StringType(), False),
            StructField("country", StringType(), True),
        ]
    )

    expected = spark.createDataFrame(
        [
            ("[redacted]", "US"),
            ("[redacted]", "IN"),
        ],
        expected_schema,
    )

    assert_df_equality(out, expected)


def test_integer_redaction_value_for_integer_column(
    spark: SparkSession, sample_config: PipelineConfig
):
    sample_config.redaction_config = [
        {
            "id": {
                "condition": "F.lower(F.trim(F.col('country'))) == 'us'",
                "redaction_value": 1111,
            }
        },
    ]

    df = spark.createDataFrame(
        [
            (1234, "US"),
            (5678, "IN"),
            (9101, "US"),
        ],
        ["id", "country"],
    )

    tr = FieldRedactionTransformer(config=sample_config, enable_logging=False)
    out = tr._transform(df)

    expected_schema = StructType(
        [
            StructField("id", LongType(), True),
            StructField("country", StringType(), True),
        ]
    )

    expected = spark.createDataFrame(
        [
            (1111, "US"),
            (5678, "IN"),
            (1111, "US"),
        ],
        expected_schema,
    )

    assert_df_equality(out, expected)


def test_conditional_redaction_with_string_redaction_value_for_integer_column_(
    spark: SparkSession, sample_config: PipelineConfig
):
    sample_config.redaction_config = [
        {
            "id": {
                "condition": "F.lower(F.trim(F.col('country'))) == 'us'",
                "redaction_value": "[redacted1]",
            }
        },
    ]

    df = spark.createDataFrame([(1123, "US"), (4567, "IN")], ["id", "country"])

    tr = FieldRedactionTransformer(config=sample_config, enable_logging=False)
    out = tr._transform(df)
    expected_schema = StructType(
        [
            StructField("id", StringType(), True),
            StructField("country", StringType(), True),
        ]
    )
    expected = spark.createDataFrame(
        [
            ("[redacted1]", "US"),
            (4567, "IN"),
        ],
        expected_schema,
    )
    with pytest.raises(SchemasNotEqualError):
        assert_df_equality(out, expected)


# =============================================================================
# Section 7: Security / eval() sandbox tests
# These tests verify that FieldRedactionTransformer's eval() sandbox correctly
# blocks code injection while still capturing the error in error_details.
# =============================================================================


def _df_with_error_col(spark, data, columns):
    """Helper: build a DataFrame with the error_details column pre-seeded."""
    from pyspark.sql.functions import lit

    df = spark.createDataFrame(data, columns)
    return df.withColumn(
        "error_details",
        lit(None).cast(
            "array<struct<error_code:string,transformer:string,field:string,"
            "error_message:string,exception:string,timestamp:string>>"
        ),
    )


def test_eval_os_expression_captured_in_error_details(
    spark: SparkSession, sample_config: PipelineConfig
):
    """
    `os.getcwd()` in a condition must be captured in error_details, NOT redact the column.
    `os` is not in the eval namespace, so a NameError is expected; the transformer
    must absorb it rather than crashing the pipeline.
    """
    df = _df_with_error_col(spark, [("alice@example.com",)], ["email"])
    sample_config.redaction_config = [
        {"email": {"condition": "os.getcwd()", "redaction_value": "[REDACTED]"}}
    ]
    tr = FieldRedactionTransformer(config=sample_config, enable_logging=False)
    result = tr._transform(df)
    # Transformer must NOT raise
    assert result is not None
    # error_details must be non-null for the affected row
    row = result.collect()[0]
    assert row["error_details"] is not None, (
        "NameError must be captured in error_details"
    )
    assert row["error_details"][0]["error_code"] == "REDACTION_CONFIG_ERROR"
    assert row["error_details"][0]["transformer"] == "FieldRedactionTransformer"
    assert row["error_details"][0]["field"] == "email"
    # Column must NOT have been redacted
    assert row["email"] == "alice@example.com"


def test_eval_open_builtin_captured_in_error_details(
    spark: SparkSession, sample_config: PipelineConfig
):
    """
    `open('/etc/passwd').read()` must be blocked: `open` is not in the sandbox.
    Error must be captured in error_details; column must be left unchanged.
    """
    df = _df_with_error_col(spark, [("bob@example.com",)], ["email"])
    sample_config.redaction_config = [
        {
            "email": {
                "condition": "open('/etc/passwd').read()",
                "redaction_value": "[REDACTED]",
            }
        }
    ]
    tr = FieldRedactionTransformer(config=sample_config, enable_logging=False)
    result = tr._transform(df)
    assert result is not None
    row = result.collect()[0]
    assert row["error_details"] is not None
    assert row["error_details"][0]["error_code"] == "REDACTION_CONFIG_ERROR"
    assert row["email"] == "bob@example.com"


def test_eval_import_blocked_captured_in_error_details(
    spark: SparkSession, sample_config: PipelineConfig
):
    """
    `__import__('os')` in a condition must be blocked: `__builtins__` is {}.
    Error captured in error_details; column unchanged.
    """
    df = _df_with_error_col(spark, [("carol@example.com",)], ["email"])
    sample_config.redaction_config = [
        {
            "email": {
                "condition": "__import__('os').system('id')",
                "redaction_value": "[REDACTED]",
            }
        }
    ]
    tr = FieldRedactionTransformer(config=sample_config, enable_logging=False)
    result = tr._transform(df)
    assert result is not None
    row = result.collect()[0]
    assert row["error_details"] is not None
    assert row["email"] == "carol@example.com"


def test_eval_valid_F_and_df_expression_works(
    spark: SparkSession, sample_config: PipelineConfig
):
    """
    A well-formed PySpark condition using F.col() must redact correctly
    with no errors captured.
    """
    df = _df_with_error_col(spark, [("US",), ("IN",)], ["country"])
    sample_config.redaction_config = [
        {
            "country": {
                "condition": "F.col('country') == 'US'",
                "redaction_value": "[REDACTED]",
            }
        }
    ]
    sample_config.default_redaction_value = "[REDACTED]"
    tr = FieldRedactionTransformer(config=sample_config, enable_logging=False)
    result = tr._transform(df)
    rows = {r["country"] for r in result.collect()}
    assert "[REDACTED]" in rows
    assert "IN" in rows
    # No rows should have error_details set
    error_rows = [r for r in result.collect() if r["error_details"] is not None]
    assert len(error_rows) == 0
    sample_config.redaction_config = [
        {
            "name": {
                "condition": "F.lower(F.trim(F.col('country'))) == 'us'",
                "redaction_value": "1",
            }
        },
        {"name": {"condition": "F.lower(F.trim(F.col('country'))) == 'in'"}},
    ]

    sample_config.default_redaction_value = "[redacted2]"
    df = spark.createDataFrame([("Alice", "US"), ("Bob", "IN")], ["name", "country"])

    tr = FieldRedactionTransformer(config=sample_config, enable_logging=False)
    out = tr._transform(df)
    expected_schema = StructType(
        [
            StructField("name", StringType(), True),
            StructField("country", StringType(), True),
        ]
    )

    expected = spark.createDataFrame(
        [
            ("1", "US"),
            ("[redacted2]", "IN"),
        ],
        expected_schema,
    )
    assert_df_equality(out, expected)
