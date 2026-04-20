"""
Unit tests for spec_factory.create_spec()

Coverage:
  P0 – routing, None returns, KeyError → ValueError promotion
  P1 – case insensitivity, empty options, unknown types
"""

import pytest

from pipeline_framework.config.spec_factory import create_spec
from pipeline_framework.config.specs.json_spec import JSONSpec

# ── P0: routing ───────────────────────────────────────────────────────────────


class TestCreateSpecRouting:
    def test_json_reader_returns_json_spec(self):
        """'json' reader type must return a JSONSpec instance."""
        spec = create_spec("json", {"json": {"options": {"multiLine": True}}})
        assert isinstance(spec, JSONSpec)

    def test_json_spec_options_populated(self):
        """Options from YAML are forwarded into the JSONSpec."""
        spec = create_spec(
            "json", {"json": {"options": {"multiLine": True, "inferSchema": False}}}
        )
        assert spec.options == {"multiLine": True, "inferSchema": False}

    def test_json_spec_empty_options(self):
        """Missing 'options' key yields an empty dict, not an error."""
        spec = create_spec("json", {"json": {}})
        assert isinstance(spec, JSONSpec)
        assert spec.options == {}

    def test_json_spec_no_json_key(self):
        """Missing 'json' block entirely also yields a valid spec with empty options."""
        spec = create_spec("json", {})
        assert isinstance(spec, JSONSpec)
        assert spec.options == {}

    def test_streaming_table_returns_none(self):
        """'streaming_table' reader needs no spec; must return None."""
        assert create_spec("streaming_table", {}) is None

    def test_unknown_reader_returns_none(self):
        """Unregistered reader types return None (not an error)."""
        assert create_spec("snowflake", {}) is None
        assert create_spec("delta", {}) is None
        assert create_spec("kafka", {}) is None


# ── P1: edge cases ────────────────────────────────────────────────────────────


class TestCreateSpecEdgeCases:
    def test_case_insensitive_json(self):
        """Reader type matching is case-insensitive."""
        assert isinstance(create_spec("JSON", {}), JSONSpec)
        assert isinstance(create_spec("Json", {}), JSONSpec)

    def test_empty_string_reader_returns_none(self):
        """Empty reader string returns None without raising."""
        assert create_spec("", {}) is None

    def test_spec_error_wrapped_as_value_error(self):
        """Spec creation failures surface as ValueError, not raw exceptions."""
        # Inject a broken spec builder to simulate a misconfigured source
        from unittest.mock import patch

        import pipeline_framework.config.spec_factory as _sf

        # The cleanest way: ensure ValueError is raised for any genuine failure.
        # We test the KeyError path by constructing a config whose 'json' key
        # causes from_config to raise KeyError internally is not straightforward,
        # so instead we verify the ValueError contract via a monkey-patch.

        with patch.object(_sf.JSONSpec, "from_config", side_effect=KeyError("missing")):
            with pytest.raises(ValueError, match="Missing required configuration"):
                create_spec("json", {"json": {}})

    def test_other_exception_wrapped_as_value_error(self):
        """Non-KeyError failures from spec builders are also wrapped in ValueError."""
        from unittest.mock import patch

        import pipeline_framework.config.spec_factory as _sf

        with patch.object(_sf.JSONSpec, "from_config", side_effect=TypeError("boom")):
            with pytest.raises(ValueError, match="Failed to create"):
                create_spec("json", {})
