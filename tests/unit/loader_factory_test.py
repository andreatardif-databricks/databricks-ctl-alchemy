"""
Unit tests for loader_factory.create_pipeline_loader()

Coverage:
  P0 – all 6 known loader type strings map to the right class
       unknown type raises ValueError
  P1 – case-sensitivity contract (LoaderFactory is case-SENSITIVE unlike ReaderFactory)
       returned instance stores config reference
       returned instance is a BaseLoader subclass

NOTE ON BEHAVIORAL GAP
----------------------
LoaderFactory uses a case-sensitive dict lookup:
    loader_type = config.loader         # no .lower()
ReaderFactory normalises with .lower(). This asymmetry is tested and
documented here so any future fix is caught as a deliberate change.
"""

import pytest

from pipeline_framework.config.pipeline_config import PipelineConfig
from pipeline_framework.loader.base_loader import BaseLoader
from pipeline_framework.loader.loader_factory import create_pipeline_loader
from pipeline_framework.loader.loaders.append_loader import AppendLoader
from pipeline_framework.loader.loaders.merge_loader import MergeLoader


@pytest.fixture()
def cfg():
    return PipelineConfig(table="orders", reader="json")


# ── P0: merge-family ──────────────────────────────────────────────────────────


class TestCreateLoaderMergeFamily:
    @pytest.mark.parametrize("loader_type", ["merge", "dlt_merge", "streaming", "cdc"])
    def test_merge_family_returns_merge_loader(self, cfg, loader_type):
        cfg.loader = loader_type
        result = create_pipeline_loader(cfg)
        assert isinstance(result, MergeLoader), (
            f"Expected MergeLoader for '{loader_type}', got {type(result).__name__}"
        )


# ── P0: append-family ────────────────────────────────────────────────────────


class TestCreateLoaderAppendFamily:
    @pytest.mark.parametrize("loader_type", ["append", "dlt_append"])
    def test_append_family_returns_append_loader(self, cfg, loader_type):
        cfg.loader = loader_type
        result = create_pipeline_loader(cfg)
        assert isinstance(result, AppendLoader), (
            f"Expected AppendLoader for '{loader_type}', got {type(result).__name__}"
        )


# ── P0: unknown type raises ───────────────────────────────────────────────────


class TestCreateLoaderUnknown:
    def test_unknown_type_raises_value_error(self, cfg):
        cfg.loader = "kafka_sink"
        with pytest.raises(ValueError, match="not found"):
            create_pipeline_loader(cfg)

    def test_empty_string_raises_value_error(self, cfg):
        cfg.loader = ""
        with pytest.raises(ValueError):
            create_pipeline_loader(cfg)


# ── P1: case sensitivity (documented gap vs ReaderFactory) ───────────────────


class TestCreateLoaderCaseSensitivity:
    """
    LoaderFactory performs case-SENSITIVE lookup.
    This differs from ReaderFactory which calls .lower() before lookup.
    The tests below lock in this current behaviour so any change is explicit.
    """

    @pytest.mark.parametrize("bad_type", ["Merge", "MERGE", "Append", "APPEND"])
    def test_uppercase_variants_raise_value_error(self, cfg, bad_type):
        cfg.loader = bad_type
        with pytest.raises(ValueError, match="not found"):
            create_pipeline_loader(cfg)


# ── P1: returned objects ──────────────────────────────────────────────────────


class TestCreateLoaderReturnedObject:
    def test_result_is_base_loader_subclass(self, cfg):
        cfg.loader = "append"
        assert isinstance(create_pipeline_loader(cfg), BaseLoader)

    def test_result_stores_config_reference(self, cfg):
        cfg.loader = "append"
        loader = create_pipeline_loader(cfg)
        assert loader.config is cfg

    def test_merge_loader_stores_config(self, cfg):
        cfg.loader = "merge"
        loader = create_pipeline_loader(cfg)
        assert loader.config is cfg
