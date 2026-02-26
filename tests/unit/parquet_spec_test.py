"""
Tests for ParquetSpec and integration with PipelineConfig
"""

import os
import sys

# add pipeline_framework to path
pipeline_framework_path = os.path.join(
    os.path.dirname(__file__), "..", "..", "src", "pipeline_framework"
)
sys.path.insert(0, pipeline_framework_path)

from config.pipeline_config import PipelineConfig
from config.specs.parquet_spec import ParquetSpec


def test_parquet_spec_from_config():
    props = {"parquet": {"options": {"mergeSchema": True}}}
    spec = ParquetSpec.from_config(props)
    assert spec.options == {"mergeSchema": True}


def test_pipeline_config_includes_parquet_spec():
    config = PipelineConfig(
        catalog="c",
        schema="s",
        table="t",
        source_path="/foo",
        reader="parquet",
        parquet_spec=ParquetSpec(options={"foo": "bar"}),
    )
    assert config.parquet_spec is not None
    assert config.parquet_spec.options.get("foo") == "bar"
