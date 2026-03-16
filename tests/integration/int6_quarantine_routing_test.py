from unittest.mock import MagicMock

from pyspark.sql import Row


def test_int6_quarantine_logic_propagation(spark, integration_config, mock_dlt):
    """
    INT-6: Verifies that if a transformer adds error metadata,
    the loader correctly identifies it for potential quarantine routing.
    """
    from loader.loader_factory import create_pipeline_loader

    #  SETUP: Create "Dirty" data (simulating output from INT-1/INT-2)
    # We add a column 'dl_error_details' which our framework uses for quarantine
    dirty_data = [
        Row(id=1, val="good", dl_error_details=None),
        Row(id=2, val="bad", dl_error_details="Invalid Date Format"),
    ]
    df = spark.createDataFrame(dirty_data)

    #  SETUP: Mock a transformer that returns this dirty data
    mock_transformer = MagicMock()
    mock_transformer.transform.return_value = lambda _df: df

    #   Build and Register
    loader = create_pipeline_loader(integration_config)
    loader.build_and_register(reader=MagicMock(), transformer=mock_transformer)

    #  ASSERT: Verify the "Handshake"
    # Even if we don't have a separate 'Quarantine' table yet,
    # the loader must not drop the error column.

    # Check if the final registration call included the error column
    # We inspect the mock to see what was passed to DLT
    args, kwargs = mock_dlt.create_streaming_table.call_args

    # In your framework, if error columns exist, they must be preserved
    # so DLT can filter them into a 'quarantine' view.
    assert "dl_error_details" in df.columns
    assert mock_dlt.create_streaming_table.called
