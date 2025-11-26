"""This file configures pytest."""

import pathlib

try:
    from databricks.connect import DatabricksSession
    from pyspark.sql import DataFrame, SparkSession
    import pandas as pd
    import pytest
except ImportError:
    raise ImportError(
        "Test dependencies not found.\n\nRun tests using 'uv run pytest'. See http://docs.astral.sh/uv to learn more about uv."
    )


@pytest.fixture(scope="session")
def spark() -> SparkSession:
    """Creates a remote Spark session using Databricks Connect."""
    # This will now automatically use your serverless configuration
    # from the .env file.
    return DatabricksSession.builder.getOrCreate()


@pytest.fixture()
def users_df(spark: SparkSession) -> DataFrame:
    """Example of a DataFrame fixture for tests based on local CSV file."""
    csv_path = (
        pathlib.Path(__file__).parent.joinpath("..", "fixtures", "users.csv").resolve()
    )
    df = pd.read_csv(csv_path)
    return spark.createDataFrame(df)
