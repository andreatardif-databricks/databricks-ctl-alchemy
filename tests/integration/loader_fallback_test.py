from unittest.mock import MagicMock

from loader.loader_factory import create_pipeline_loader


def test_append_loader_contract(spark, integration_config, mock_dlt):
    """
    Requirement: AppendLoader calls build_append_flow()
    and does NOT register a CDC flow.
    """

    integration_config.loader = "append"
    # Append doesn't require primary keys - this is what the ticket means
    integration_config.primary_keys = []

    loader = create_pipeline_loader(integration_config)

    # Reset mock to clear any calls from factory/init
    mock_dlt.reset_mock()

    # ACT
    loader.build_and_register(reader=MagicMock(), transformer=None)

    # ASSERT
    # AppendLoader calls register_streaming_table (dp.create_streaming_table)
    # and build_append_flow (dp.append_flow)
    assert mock_dlt.create_streaming_table.called
    assert mock_dlt.append_flow.called

    # Ensure CDC was NEVER called
    assert not mock_dlt.create_auto_cdc_flow.called


def test_merge_loader_contract_and_fallback(spark, integration_config, mock_dlt):
    """
    Requirement: MergeLoader calls cdc_flow, streaming_table, and view.
    Requirement: Verify fallback to 'load_ts' when sequence_by is None/Empty.
    """
    from loader.loader_factory import create_pipeline_loader

    integration_config.loader = "merge"
    integration_config.primary_keys = ["id"]  # Simulate primary keys provided
    integration_config.sequence_by = []  # Simulate missing config
    integration_config.spark = spark

    loader = create_pipeline_loader(integration_config)

    mock_dlt.reset_mock()

    # ACT
    loader.build_and_register(reader=MagicMock(), transformer=None)

    # ASSERT: Check DLT registrations
    assert mock_dlt.create_streaming_table.called
    assert mock_dlt.view.called

    # ASSERT: The 'Hard' Requirement - Fallback to load_ts
    # We look at the calls to create_auto_cdc_flow
    args, kwargs = mock_dlt.create_auto_cdc_flow.call_args

    # In your StreamingTableBuilder, the 'sequence_by' kwarg passed to dp
    # should be a Column object pointing to 'load_ts'
    actual_seq_col = kwargs.get("sequence_by")
    assert str(actual_seq_col) == "Column<'load_ts'>" or "load_ts" in str(
        actual_seq_col
    ), f"CDC Flow did not fallback to load_ts! Got: {actual_seq_col}"
