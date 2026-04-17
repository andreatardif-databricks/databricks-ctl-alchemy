"""
Unit tests for StreamingPipelineCoordinator

All factory calls are mocked so these tests focus on the coordination contract
(correct call order, correct arguments) without running real Spark/DLT.

Coverage:
  P0 – run() invokes create_reader, create_transformer_pipeline, create_pipeline_loader
       run() calls loader.build_and_register(reader, transformer)
       run() returns the loader instance
  P1 – None transformer is passed through when transformer list is empty
       coordinator stores config and spark references
"""

from unittest.mock import MagicMock, patch

import pytest

from pipeline_framework.config.pipeline_config import PipelineConfig
from pipeline_framework.pipeline_coordinator import StreamingPipelineCoordinator

_COORDINATOR_MOD = "pipeline_framework.pipeline_coordinator"


@pytest.fixture()
def cfg():
    return PipelineConfig(
        table="orders",
        reader="json",
        loader="append",
        transformers=["load_timestamp"],
    )


@pytest.fixture()
def mock_reader():
    return MagicMock(name="reader")


@pytest.fixture()
def mock_transformer():
    return MagicMock(name="transformer")


@pytest.fixture()
def mock_loader():
    return MagicMock(name="loader")


# ── P0: run() coordination contract ──────────────────────────────────────────


class TestCoordinatorRun:
    def test_run_calls_create_reader_with_config(
        self, cfg, mock_reader, mock_transformer, mock_loader
    ):
        with (
            patch(
                f"{_COORDINATOR_MOD}.create_reader", return_value=mock_reader
            ) as p_reader,
            patch(
                f"{_COORDINATOR_MOD}.create_transformer_pipeline",
                return_value=mock_transformer,
            ),
            patch(
                f"{_COORDINATOR_MOD}.create_pipeline_loader", return_value=mock_loader
            ),
        ):
            StreamingPipelineCoordinator(cfg).run()
            p_reader.assert_called_once_with(cfg)

    def test_run_calls_create_transformer_pipeline_with_transformers_and_config(
        self, cfg, mock_reader, mock_transformer, mock_loader
    ):
        with (
            patch(f"{_COORDINATOR_MOD}.create_reader", return_value=mock_reader),
            patch(
                f"{_COORDINATOR_MOD}.create_transformer_pipeline",
                return_value=mock_transformer,
            ) as p_tx,
            patch(
                f"{_COORDINATOR_MOD}.create_pipeline_loader", return_value=mock_loader
            ),
        ):
            StreamingPipelineCoordinator(cfg).run()
            p_tx.assert_called_once_with(cfg.transformers, cfg)

    def test_run_calls_create_pipeline_loader_with_config(
        self, cfg, mock_reader, mock_transformer, mock_loader
    ):
        with (
            patch(f"{_COORDINATOR_MOD}.create_reader", return_value=mock_reader),
            patch(
                f"{_COORDINATOR_MOD}.create_transformer_pipeline",
                return_value=mock_transformer,
            ),
            patch(
                f"{_COORDINATOR_MOD}.create_pipeline_loader", return_value=mock_loader
            ) as p_loader,
        ):
            StreamingPipelineCoordinator(cfg).run()
            p_loader.assert_called_once_with(cfg)

    def test_run_calls_build_and_register_on_loader(
        self, cfg, mock_reader, mock_transformer, mock_loader
    ):
        with (
            patch(f"{_COORDINATOR_MOD}.create_reader", return_value=mock_reader),
            patch(
                f"{_COORDINATOR_MOD}.create_transformer_pipeline",
                return_value=mock_transformer,
            ),
            patch(
                f"{_COORDINATOR_MOD}.create_pipeline_loader", return_value=mock_loader
            ),
        ):
            StreamingPipelineCoordinator(cfg).run()
            mock_loader.build_and_register.assert_called_once_with(
                mock_reader, mock_transformer
            )

    def test_run_returns_loader(self, cfg, mock_reader, mock_transformer, mock_loader):
        with (
            patch(f"{_COORDINATOR_MOD}.create_reader", return_value=mock_reader),
            patch(
                f"{_COORDINATOR_MOD}.create_transformer_pipeline",
                return_value=mock_transformer,
            ),
            patch(
                f"{_COORDINATOR_MOD}.create_pipeline_loader", return_value=mock_loader
            ),
        ):
            result = StreamingPipelineCoordinator(cfg).run()
            assert result is mock_loader


# ── P1: None transformer path ─────────────────────────────────────────────────


class TestCoordinatorNoneTransformer:
    def test_none_transformer_passed_to_build_and_register(
        self, cfg, mock_reader, mock_loader
    ):
        """When factory returns None transformer, it is forwarded as-is."""
        with (
            patch(f"{_COORDINATOR_MOD}.create_reader", return_value=mock_reader),
            patch(f"{_COORDINATOR_MOD}.create_transformer_pipeline", return_value=None),
            patch(
                f"{_COORDINATOR_MOD}.create_pipeline_loader", return_value=mock_loader
            ),
        ):
            StreamingPipelineCoordinator(cfg).run()
            mock_loader.build_and_register.assert_called_once_with(mock_reader, None)


# ── P1: init stores references ────────────────────────────────────────────────


class TestCoordinatorInit:
    def test_config_stored(self, cfg):
        coord = StreamingPipelineCoordinator(cfg)
        assert coord.config is cfg

    def test_spark_stored_when_provided(self, cfg):
        mock_spark = MagicMock()
        coord = StreamingPipelineCoordinator(cfg, spark=mock_spark)
        assert coord.spark is mock_spark

    def test_spark_is_none_by_default(self, cfg):
        coord = StreamingPipelineCoordinator(cfg)
        assert coord.spark is None
