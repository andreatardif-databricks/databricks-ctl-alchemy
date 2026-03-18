import os
import sys

import pytest

pipeline_framework_path = os.path.join(
    os.path.dirname(__file__), "..", "..", "src", "pipeline_framework"
)
sys.path.insert(0, pipeline_framework_path)
from config.pipeline_config import PipelineConfig

# Define the "Isolation Test Matrix"
# (YAML Path, Table Name, Expected Primary Keys, Expected Transformers)
ISOLATION_CASES = [
    (
        "src/pipeline_framework/pipelines/alchemer/tables.conf",
        "survey",
        ["survey_id"],
        ["load_timestamp"],
    ),
    (
        "src/pipeline_framework/pipelines/salesforce/tables.conf",
        "account",
        ["id"],
        ["lowercase_columns", "load_timestamp", "redaction"],
    ),
    (
        "src/pipeline_framework/pipelines/chimera/tables.conf",
        "follow_up_prompts_ctl",
        ["id"],
        ["load_timestamp", "batch_privateai_scrubber", "redaction"],
    ),
]


@pytest.mark.parametrize(
    "yaml, table, expected_keys, expected_transformers", ISOLATION_CASES
)
def test_int8_multi_pipeline_isolation(
    yaml, table, expected_keys, expected_transformers
):
    """
    INT-8: Ensures each pipeline/table remains isolated.
    Tests that Alchemer, Salesforce, and Chimera resolve their own
    unique identities and transformer chains.
    """
    config = PipelineConfig.from_unified_yaml(
        yaml_path=yaml,
        table_name=table,
        layer="silver",
        env="prod",
        affiliate_suffix="ctl",
    )

    # 1. Verify Primary Keys (Precedence Logic)
    assert config.primary_keys == expected_keys, f"Identity leak/error in {table}!"

    # 2. Verify Transformer Chain (Merge Logic)
    for transformer in expected_transformers:
        assert transformer in config.transformers, f"Missing {transformer} in {table}!"

    # 3. Verify Path Substitution (Substitution Logic)
    assert "${env}" not in config.source_path
    assert "ctl_prod_bronze" in config.source_path


def test_int8_missing_table_failure():
    """Ensures searching for a non-existent table fails loudly."""
    with pytest.raises(ValueError, match="Table 'fake_table' not found"):
        PipelineConfig.from_unified_yaml(
            yaml_path="src/pipeline_framework/pipelines/alchemer/tables.conf",
            table_name="fake_table",
            layer="silver",
            env="dev",
            affiliate_suffix="ctl",
        )
