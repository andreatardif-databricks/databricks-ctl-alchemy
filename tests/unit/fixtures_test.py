"""
Shared test fixtures to reduce boilerplate across unit tests.

These fixtures provide common mock setups that are reused across multiple test files.
"""

# ruff: noqa: S101, E402
from unittest.mock import Mock

import pytest


@pytest.fixture
def mock_spark_reader_chain():
    """
    Fixture providing a mocked Spark reader chain for cloudFiles testing.

    Returns a mock object that simulates the Spark readStream.format().option().load()
    chain pattern. Use this to reduce boilerplate in tests that verify reader
    configuration without needing actual Spark runtime.

    Usage:
        def test_something(mock_spark_reader_chain):
            with mock.patch("module.SparkSession") as mock_spark:
                mock_spark.builder.getOrCreate.return_value.readStream.format.return_value.option.return_value = mock_spark_reader_chain

                # Your test code
                reader.read()

                # Verify option calls
                option_calls = mock_spark_reader_chain.option.call_args_list
    """
    mock_chain = Mock()
    mock_chain.option.return_value = mock_chain
    mock_chain.load.return_value = Mock()  # Mock DataFrame
    mock_chain.schema.return_value = mock_chain
    return mock_chain
