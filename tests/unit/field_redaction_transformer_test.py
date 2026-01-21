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
    ConfigError,
    FieldRedactionTransformer,
)


@pytest.fixture
def sample_config():
    """Create a sample PipelineConfig for testing"""
    return PipelineConfig(
        table="test_table",
        catalog="test_catalog",
        schema="test_schema",
        reader="json",
        loader="append",
    )


def test_unconditional_redaction_entire_column(
    spark: SparkSession, sample_config: PipelineConfig
):
    # Attach redaction_config to the existing PipelineConfig
    redaction_rules = [
        {"email": {"condition": None, "redaction_value": "[redacted]"}},
    ]
    sample_config.otherproperties = {"default_redaction_value": "[redacted]"}

    df = spark.createDataFrame(
        [
            ("alice@example.com", "US"),
            ("bob@example.com", "IN"),
            (None, "UK"),
        ],
        ["email", "country"],
    )

    tr = FieldRedactionTransformer(
        config=sample_config, transformer_config=redaction_rules, enable_logging=False
    )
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
    redaction_rules = [
        {
            "phone": {
                "condition": "F.col('country')== 'US'",
                "redaction_value": "[redacted]",
            }
        },
    ]
    sample_config.otherproperties = {"default_redaction_value": "[redacted]"}

    df = spark.createDataFrame(
        [
            ("111-222", "US"),
            ("333-444", "IN"),
            ("555-666", "US"),
        ],
        ["phone", "country"],
    )

    tr = FieldRedactionTransformer(
        config=sample_config, transformer_config=redaction_rules, enable_logging=False
    )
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
    redaction_rules = [
        {"email": {"condition": None, "redaction_value": "[redacted]"}},
        {
            "message": {
                "condition": "F.col('message').rlike('(?i)secret')",
                "redaction_value": "[redacted]",
            }
        },
    ]
    sample_config.otherproperties = {"default_redaction_value": "[redacted]"}

    df = spark.createDataFrame(
        [
            ("this is secret", "alice@example.com", "US"),
            ("public", "bob@example.com", "IN"),
            ("secret", "carol@example.com", "IN"),
        ],
        ["message", "email", "country"],
    )

    tr = FieldRedactionTransformer(
        config=sample_config, transformer_config=redaction_rules, enable_logging=False
    )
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
    redaction_rules = [
        {"name": {"condition": "true", "redaction_value": "[redacted]"}},
    ]
    sample_config.otherproperties = {"default_redaction_value": "[redacted]"}

    df = spark.createDataFrame(
        [
            ("alice", "US"),
            ("bob", "IN"),
        ],
        ["name", "country"],
    )

    tr = FieldRedactionTransformer(
        config=sample_config, transformer_config=redaction_rules, enable_logging=False
    )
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


def test_invalid_condition_expression_raises_error(
    spark: SparkSession, sample_config: PipelineConfig
):
    sample_config.redaction_config = [
        # Invalid Python expression (syntax error)
        {
            "message": {
                "condition": "F.col('score') ==",
                "redaction_value": "[redacted]",
            }
        },
    ]
    sample_config.default_redaction_value = "[redacted]"

    df = spark.createDataFrame(
        [
            ("x", 1),
            ("y", 2),
        ],
        ["message", "score"],
    )

    redaction_rules = sample_config.redaction_config
    sample_config.otherproperties = {
        "default_redaction_value": sample_config.default_redaction_value
    }
    tr = FieldRedactionTransformer(
        config=sample_config, transformer_config=redaction_rules, enable_logging=True
    )

    with pytest.raises(ConfigError) as excinfo:
        tr._transform(df)

    msg = str(excinfo.value)
    assert "Invalid YML configuration" in msg or "Invalid configuration in YML" in msg
    assert "column 'message'" in msg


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

    redaction_rules = sample_config.redaction_config
    sample_config.otherproperties = {
        "default_redaction_value": sample_config.default_redaction_value
    }
    tr = FieldRedactionTransformer(
        config=sample_config, transformer_config=redaction_rules, enable_logging=False
    )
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
        {"id": {"condition": "F.col('country') == 'US'", "redaction_value": 1111}},
    ]

    df = spark.createDataFrame(
        [
            (1234, "US"),
            (5678, "IN"),
            (9101, "US"),
        ],
        ["id", "country"],
    )

    redaction_rules = sample_config.redaction_config
    sample_config.otherproperties = {}
    tr = FieldRedactionTransformer(
        config=sample_config, transformer_config=redaction_rules, enable_logging=False
    )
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
                "condition": "F.col('country') == 'US'",
                "redaction_value": "[redacted1]",
            }
        },
    ]

    df = spark.createDataFrame([(1123, "US"), (4567, "IN")], ["id", "country"])

    redaction_rules = sample_config.redaction_config
    sample_config.otherproperties = {}
    tr = FieldRedactionTransformer(
        config=sample_config, transformer_config=redaction_rules, enable_logging=False
    )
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


def test_multiple_rules_same_column(spark: SparkSession, sample_config: PipelineConfig):
    sample_config.redaction_config = [
        {"name": {"condition": "F.col('country') == 'US'", "redaction_value": "1"}},
        {"name": {"condition": "F.col('country') == 'IN'"}},
    ]

    df = spark.createDataFrame([("Alice", "US"), ("Bob", "IN")], ["name", "country"])

    redaction_rules = sample_config.redaction_config
    sample_config.otherproperties = {"default_redaction_value": "[redacted2]"}
    tr = FieldRedactionTransformer(
        config=sample_config, transformer_config=redaction_rules, enable_logging=False
    )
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
