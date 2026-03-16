import sys
from pathlib import Path

# Add src directory to path for imports
sys.path.insert(0, str(Path(__file__).parent.parent.parent / "src"))

from loader.base_loader import PipelineConfig
from pyspark.sql import SparkSession
from transformer.transformers.lowercase_columns_transformer import (
    LowercaseColumnsTransformer,
)


def test_lowercase_columns_transformer_renames_columns(spark: SparkSession):
    cfg = PipelineConfig(
        table="test",
        catalog="ctl_dev_bronze",
        schema="salesforce",
        reader="json",
        loader="merge",
    )

    df = spark.createDataFrame(
        [
            (1, "Alice", "ALICE@EXAMPLE.COM"),
            (2, "Bob", "BOB@EXAMPLE.COM"),
        ],
        ["Id", "Name", "EMAIL"],
    )

    tr = LowercaseColumnsTransformer(cfg, enable_logging=False)
    out = tr._transform(df)

    # Column names should all be lower-case
    assert list(out.columns) == ["id", "name", "email"]

    # Values should be preserved
    rows = sorted([tuple(r) for r in out.collect()])
    assert rows == [(1, "Alice", "ALICE@EXAMPLE.COM"), (2, "Bob", "BOB@EXAMPLE.COM")]
