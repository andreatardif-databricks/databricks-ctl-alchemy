# ruff: noqa: S101, E402
"""
Validate all pipeline table configs via PipelineConfig.from_unified_yaml().
"""

import sys
from pathlib import Path

import pytest
import yaml

sys.path.insert(0, str(Path(__file__).parent.parent.parent / "src"))

from pipeline_framework.config.pipeline_config import PipelineConfig


def _config_cases() -> list[tuple[str, str, str]]:
    pipelines_dir = (
        Path(__file__).parent.parent.parent / "src" / "pipeline_framework" / "pipelines"
    )
    table_files = sorted(pipelines_dir.rglob("tables.yml"))
    cases: list[tuple[str, str, str]] = []

    for table_file in table_files:
        with table_file.open(encoding="utf-8") as f:
            config = yaml.safe_load(f) or {}

        for table in config.get("tables", []):
            table_name = table.get("table")
            if not table_name:
                continue
            for layer in ("bronze", "silver"):
                cases.append((str(table_file), table_name, layer))

    return cases


@pytest.mark.parametrize(
    ("yaml_path", "table_name", "layer"),
    _config_cases(),
    ids=lambda c: c,
)
def test_all_pipeline_configs_load(yaml_path: str, table_name: str, layer: str):
    """Ensure all discovered table/layer configs instantiate cleanly."""
    try:
        PipelineConfig.from_unified_yaml(
            yaml_path=yaml_path,
            table_name=table_name,
            layer=layer,
        )
    except Exception as exc:  # pragma: no cover - failure path only
        pytest.fail(
            f"Invalid config for {yaml_path} table={table_name} layer={layer}: {exc}"
        )
