import pytest
from unittest.mock import MagicMock, patch
import sys
import os

# 1. SETUP: Ensure the framework is in the Python path
pipeline_framework_path = os.path.join(
    os.path.dirname(__file__), "..", "..", "src", "pipeline_framework"
)
sys.path.insert(0, pipeline_framework_path)

# 2. MOCK: DLT boundary for local execution
with patch.dict(sys.modules, {"pyspark.pipelines": MagicMock()}):
    from config.pipeline_config import PipelineConfig

def test_int5_salesforce_silver_path():
    """
    INT-5: Verifies Salesforce Silver path resolution.
    Checks catalog/schema merging and ${env} substitution.
    """
    env = "dev"
    sf_config = PipelineConfig.from_unified_yaml(
        yaml_path="src/pipeline_framework/pipelines/salesforce/tables.conf",
        table_name="account",
        layer="silver",
        env=env,
        affiliate_suffix="ctl"
    )
    
    # Expected Unity Catalog format: {catalog}.{schema}.{table}
    expected = f"ctl_{env}_bronze.salesforcedb.account"
    
    assert sf_config.source_path == expected, (
        f"Salesforce Path Error! Expected: {expected}, Got: {sf_config.source_path}"
    )

def test_int5_alchemer_silver_path():
    """
    INT-5: Verifies Alchemer Silver path resolution.
    """
    al_config = PipelineConfig.from_unified_yaml(
        yaml_path="src/pipeline_framework/pipelines/alchemer/tables.conf",
        table_name="survey",
        layer="silver",
        env="dev",
        affiliate_suffix="ctl"
    )
    
    expected = "ctl_dev_bronze.alchemerdb.survey"
    assert al_config.source_path == expected, (
        f"Alchemer Path Error! Expected: {expected}, Got: {al_config.source_path}"
    )

def test_int5_chimeradb_bronze_s3_resolution():
    """
    INT-5: Verifies ChimeraDB Bronze S3 path substitution.
    Checks if ${env} is correctly replaced in the S3 URI.
    """
    env = "dev"
    affiliate = "dedryrun"
    
    bronze_cfg = PipelineConfig.from_unified_yaml(
        yaml_path="src/pipeline_framework/pipelines/chimera/tables.conf",
        table_name=f"follow_up_prompts_{affiliate}",
        layer="bronze",
        env=env,
        affiliate_suffix=affiliate
    )

    # Verify S3 Path Substitution for Redpanda ingest
    # Path should not contain the literal string '${env}'
    assert f"ctl-{env}-cdc" in bronze_cfg.source_path
    assert "${env}" not in bronze_cfg.source_path
    assert bronze_cfg.source_path.startswith("s3://")

def test_int5_chimeradb_dynamic_table_name():
    """
    INT-5: Verifies ChimeraDB table name resolution using ${affiliate_suffix}.
    """
    affiliate = "dedryrun"
    
    config = PipelineConfig.from_unified_yaml(
        yaml_path="src/pipeline_framework/pipelines/chimera/tables.conf",
        table_name=f"follow_up_prompts_{affiliate}",
        layer="bronze",
        env="dev",
        affiliate_suffix=affiliate
    )
    
    # Ensure the table name in the config object is fully resolved
    assert config.table == f"follow_up_prompts_{affiliate}"
    assert "${affiliate_suffix}" not in config.table