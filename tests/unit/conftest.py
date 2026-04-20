"""
Unit-test conftest: path setup, DLT mocks, and shared fixtures.

These fixtures run without a live Databricks Connect session.  Tests that
genuinely need Spark (e.g. VRD, field-redaction) continue to use the
session-scoped 'spark' fixture declared in the root conftest.py.
"""

import importlib
import importlib.abc
import importlib.machinery
import sys
from pathlib import Path
from unittest.mock import MagicMock

import pytest

# ── Sys-path setup (must happen before any framework import) ─────────────────
# Both entries are required:
#   src/                  → long-path imports: `from pipeline_framework.X import Y`
#   src/pipeline_framework/ → short-path imports used internally: `from config.X import Y`
_here = Path(__file__).parent
_src = _here.parent.parent / "src"
_framework = _src / "pipeline_framework"

for _p in (str(_src), str(_framework)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

# ── DLT / Databricks module mocks ────────────────────────────────────────────
# pyspark.pipelines and dlt are DLT-runtime-only; they are never available
# outside a live DLT pipeline context, so we always replace them.
_dp_mock = MagicMock(name="pyspark.pipelines")
sys.modules["pyspark.pipelines"] = _dp_mock
sys.modules["dlt"] = MagicMock(name="dlt")

# Patch the attribute on the pyspark package so that
#   `from pyspark import pipelines as dp`
# picks up the mock even if pyspark is already cached in sys.modules.
try:
    import pyspark as _pyspark

    _pyspark.pipelines = _dp_mock
except Exception:  # noqa: S110
    pass

# Pre-empt Databricks SDK modules that have credential-requiring side effects
# at import time (e.g. RemoteDbUtils() in databricks.sdk.runtime.__init__).
# We always mock these for unit tests regardless of whether the package is
# installed, so they never attempt a live connection.
for _mod in ("databricks.sdk.runtime", "databricks.sdk.core"):
    if _mod not in sys.modules:
        sys.modules[_mod] = MagicMock(name=_mod)

# ── Module aliasing: unify short-path and long-path class identities ──────────
# Source files use short-path imports (e.g. `from loader.loaders... import X`)
# because `src/pipeline_framework/` is on sys.path.
# Peer test files use long-path imports (`from pipeline_framework.loader... import X`).
# With both paths in sys.path Python loads the same .py file twice under two
# different module names → isinstance() fails across the factory boundary.
#
# Fix: MetaPathFinder that intercepts `pipeline_framework.X` at find_spec time,
# loads the canonical short-path module first, and returns a real ModuleSpec
# backed by a no-op loader that serves the already-loaded module object.
# Returning a real spec (not None) stops downstream finders from re-loading
# the file and overwriting the alias with a fresh module object.


class _AliasLoader(importlib.abc.Loader):
    """Loader that returns an already-initialized module as-is."""

    def __init__(self, module: object) -> None:
        self._module = module

    def create_module(self, spec: importlib.machinery.ModuleSpec) -> object:
        return self._module

    def exec_module(self, module: object) -> None:
        pass  # Module is already fully initialized; nothing to execute.


class _PipelineFrameworkAliasFinder(importlib.abc.MetaPathFinder):
    """Redirect pipeline_framework.X imports to the canonical short-path X module."""

    _PFX = "pipeline_framework."

    def find_spec(self, fullname, path, target=None):
        if not fullname.startswith(self._PFX):
            return None
        short = fullname[len(self._PFX) :]
        if not short:
            return None
        # Ensure the short-path module is loaded first (it becomes canonical).
        if short not in sys.modules:
            try:
                importlib.import_module(short)
            except Exception:
                return None  # propagate to normal finders
        if short not in sys.modules:
            return None
        canonical = sys.modules[short]
        is_pkg = hasattr(canonical, "__path__")
        spec = importlib.machinery.ModuleSpec(
            name=fullname,
            loader=_AliasLoader(canonical),
            origin=getattr(getattr(canonical, "__spec__", None), "origin", None),
            is_package=is_pkg,
        )
        if is_pkg:
            spec.submodule_search_locations = list(getattr(canonical, "__path__", []))
        return spec


sys.meta_path.insert(0, _PipelineFrameworkAliasFinder())


# ── Fixtures ──────────────────────────────────────────────────────────────────


@pytest.fixture()
def mock_dp():
    """Return the pyspark.pipelines mock; state is reset before and after each test."""
    _dp_mock.reset_mock()
    yield _dp_mock
    _dp_mock.reset_mock()


@pytest.fixture()
def temp_yaml_file(tmp_path):
    """Write a YAML string to a temp file and return its path string."""

    def _write(content: str) -> str:
        p = tmp_path / "pipeline.yml"
        p.write_text(content)
        return str(p)

    return _write


@pytest.fixture()
def mock_aws_secrets(monkeypatch):
    """Prevent real AWS calls; returns the stubbed boto3 client."""
    import boto3

    mock_client = MagicMock()
    mock_client.get_secret_value.return_value = {
        "SecretString": '{"username": "test_user", "password": "test_secret"}'
    }
    monkeypatch.setattr(boto3, "client", lambda *a, **kw: mock_client)
    return mock_client


@pytest.fixture()
def base_config():
    """Minimal PipelineConfig for factory / builder tests (no Spark required)."""
    from pipeline_framework.config.pipeline_config import PipelineConfig

    return PipelineConfig(table="test_table", reader="json", loader="append")
