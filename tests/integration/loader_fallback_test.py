import os
from unittest.mock import MagicMock, patch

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

    ENV_MAPPINGS = {
        "external-contractors": "external_contractors_v4c",
    }

    env_name = (
        os.getenv("DATABRICKS_WORKSPACE")
        or os.getenv("DATABRICKS_CONFIG_PROFILE")
        or "ctl-dev"
    )
    # Parse {client}-{env} pattern
    if "-" in env_name:
        parts = env_name.split("-", 1)  # Split on first hyphen only
        catalog_prefix = parts[0]
        env_part = parts[1]

        # Apply special mappings, otherwise convert hyphens to underscores
        bundle_env = ENV_MAPPINGS.get(env_part, env_part.replace("-", "_"))
    else:
        catalog_prefix, bundle_env = ("ctl", env_name.replace("-", "_"))

    integration_config.loader = "merge"
    integration_config.primary_keys = ["id"]  # Simulate primary keys provided
    integration_config.sequence_by = []  # Simulate missing config
    integration_config.spark = spark
    integration_config.source_catalog = f"{catalog_prefix}_{bundle_env}_bronze"
    integration_config.source_schema = "commons"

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
    # should be a Column object pointing to 'last_modified_time'
    actual_seq_col = kwargs.get("sequence_by")
    assert str(
        actual_seq_col
    ) == "Column<'last_modified_time'>" or "last_modified_time" in str(
        actual_seq_col
    ), f"CDC Flow did not fallback to last_modified_time! Got: {actual_seq_col}"


@patch("loader.loaders.merge_loader.is_table_exist", return_value=True)
@patch("loader.loaders.merge_loader.DeltaTable.forName")
def test_merge_loader_reprocessing_table_exists_uses_delta_resolution(
    mock_for_name, mock_table_exist, integration_config, mock_dlt
):
    """When reprocessing table exists, MergeLoader reads it via DeltaTable API."""
    integration_config.loader = "merge"
    integration_config.primary_keys = ["id"]
    integration_config.sequence_by = []
    integration_config.source_catalog = ""
    integration_config.source_schema = ""
    integration_config.metadata = {"layer": "bronze"}
    integration_config.spark = MagicMock()

    replay_df = MagicMock()
    replay_filtered_df = MagicMock()
    replay_filtered_df.isEmpty.return_value = True
    replay_df.filter.return_value = replay_filtered_df
    mock_for_name.return_value.toDF.return_value = replay_df

    loader = create_pipeline_loader(integration_config)
    mock_dlt.reset_mock()

    loader.build_and_register(reader=MagicMock(), transformer=None)

    mock_table_exist.assert_called_once_with(
        spark=integration_config.spark, table_full_name="reprocessing_records"
    )
    mock_for_name.assert_called_once_with(
        integration_config.spark, "reprocessing_records"
    )
    assert not integration_config.spark.table.called
