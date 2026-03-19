from config.pipeline_config import PipelineConfig


def test_int9_user_prefix_local_isolation():
    """
    INT-9: Verifies that user_prefix correctly isolates resources
    in local/dev mode.
    """
    yaml_path = "src/pipeline_framework/pipelines/alchemer/tables.conf"

    # Developer A (John)
    config_john = PipelineConfig.from_unified_yaml(
        yaml_path=yaml_path,
        table_name="survey",
        layer="silver",
        env="dev",
        affiliate_suffix="ctl",
        user_prefix="john",
    )

    # Developer B (Jane)
    config_jane = PipelineConfig.from_unified_yaml(
        yaml_path=yaml_path,
        table_name="survey",
        layer="silver",
        env="dev",
        affiliate_suffix="ctl",
        user_prefix="jane",
    )

    # ASSERT: The source paths should be unique to each developer
    assert "john" in config_john.source_path
    assert "jane" in config_jane.source_path
    assert config_john.source_path != config_jane.source_path
