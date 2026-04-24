"""
Unit tests for ConfigLoader
"""

import sys
import textwrap
from pathlib import Path
from unittest.mock import Mock, patch

import pytest
import yaml

# Add src directory to path for imports
sys.path.insert(0, str(Path(__file__).parent.parent.parent / "src"))

# Mock Databricks-specific imports before importing
sys.modules["pyspark.pipelines"] = Mock()
sys.modules["databricks.sdk.core"] = Mock()

from pipeline_framework.config.config_loader import ConfigLoader


class TestConfigLoader:
    """Test ConfigLoader class"""

    def test_apply_environment_substitution_single_var(self):
        """Test substituting a single environment variable"""
        loader = ConfigLoader()
        content = "catalog: ctl_${env}_bronze"
        result = loader.apply_environment_substitution(content, {"env": "dev"})
        assert result == "catalog: ctl_dev_bronze"

    def test_apply_environment_substitution_multiple_vars(self):
        """Test substituting multiple environment variables"""
        loader = ConfigLoader()
        content = "path: s3://${bucket}/${env}/data"
        result = loader.apply_environment_substitution(
            content, {"bucket": "my-bucket", "env": "prod"}
        )
        assert result == "path: s3://my-bucket/prod/data"

    def test_apply_environment_substitution_multiple_occurrences(self):
        """Test substituting same variable multiple times"""
        loader = ConfigLoader()
        content = "catalog: ctl_${env}_bronze\nschema: ${env}_schema"
        result = loader.apply_environment_substitution(content, {"env": "stage"})
        assert "ctl_stage_bronze" in result
        assert "stage_schema" in result

    # ── P0: Negative tests ─────────────────────────────────────────────────────

    def test_load_yaml_raises_file_not_found_when_path_missing(self, tmp_path):
        """load_yaml must raise FileNotFoundError for a non-existent path."""
        loader = ConfigLoader()
        with pytest.raises(FileNotFoundError):
            loader.load_yaml(str(tmp_path / "does_not_exist.yml"))

    def test_load_yaml_raises_yaml_error_on_malformed_content(self, tmp_path):
        """load_yaml must raise yaml.YAMLError for malformed YAML content."""
        bad_yaml = tmp_path / "bad.yml"
        bad_yaml.write_text("key: [unclosed bracket\n  nested: value")
        loader = ConfigLoader()
        with pytest.raises(yaml.YAMLError):
            loader.load_yaml(str(bad_yaml))

    # ── P1: Substitution edge cases ────────────────────────────────────────────

    def test_apply_environment_substitution_variable_appears_multiple_times_same_string(
        self,
    ):
        """A placeholder appearing 3 times in the same string must all be replaced."""
        loader = ConfigLoader()
        content = "a: ${env}, b: ${env}, c: ${env}"
        result = loader.apply_environment_substitution(content, {"env": "dev"})
        assert result == "a: dev, b: dev, c: dev"

    def test_apply_environment_substitution_no_matching_variable_leaves_placeholder(
        self,
    ):
        """A placeholder with no matching substitution key is left unchanged."""
        loader = ConfigLoader()
        content = "catalog: ${other_var}"
        result = loader.apply_environment_substitution(content, {"env": "dev"})
        assert result == "catalog: ${other_var}"

    def test_load_and_substitute_with_empty_substitutions_dict(self, tmp_path):
        """An empty substitutions dict must return the parsed YAML unchanged."""
        loader = ConfigLoader()
        p = tmp_path / "plain.yml"
        p.write_text("key: value\n")
        result = loader.load_and_substitute(str(p), {})
        assert result == {"key": "value"}

    def test_load_and_substitute_variable_not_in_substitutions_left_as_is(
        self, tmp_path
    ):
        """Unresolved ${env} placeholder survives yaml.safe_load as a plain string."""
        loader = ConfigLoader()
        p = tmp_path / "unresolved.yml"
        p.write_text("catalog: ${env}_bronze\n")
        result = loader.load_and_substitute(str(p), {})
        assert result["catalog"] == "${env}_bronze"


class TestDeepMerge:
    """Tests for ConfigLoader.deep_merge"""

    def test_scalar_in_override_wins(self):
        base = {"batch_size": 100, "url": "http://dev"}
        override = {"batch_size": 500}
        result = ConfigLoader.deep_merge(base, override)
        assert result["batch_size"] == 500
        assert result["url"] == "http://dev"

    def test_key_only_in_base_is_preserved(self):
        base = {"a": 1, "b": 2}
        override = {"b": 99}
        result = ConfigLoader.deep_merge(base, override)
        assert result["a"] == 1
        assert result["b"] == 99

    def test_key_only_in_override_is_added(self):
        base = {"a": 1}
        override = {"b": 2}
        result = ConfigLoader.deep_merge(base, override)
        assert result == {"a": 1, "b": 2}

    def test_nested_dict_is_recursively_merged(self):
        base = {"privateai": {"url": "http://dev", "batch_size": 100, "retries": 3}}
        override = {"privateai": {"batch_size": 500}}
        result = ConfigLoader.deep_merge(base, override)
        assert result["privateai"]["url"] == "http://dev"
        assert result["privateai"]["batch_size"] == 500
        assert result["privateai"]["retries"] == 3

    def test_list_in_override_replaces_base_list(self):
        """Lists are replaced wholesale, not element-merged."""
        base = {"entity_types": ["NAME", "EMAIL"]}
        override = {"entity_types": ["SSN"]}
        result = ConfigLoader.deep_merge(base, override)
        assert result["entity_types"] == ["SSN"]

    def test_deeply_nested_merge(self):
        base = {
            "privateai": {
                "config": {
                    "entity_detection": {"return_entity": True, "accuracy": "high"}
                }
            }
        }
        override = {
            "privateai": {"config": {"entity_detection": {"accuracy": "standard"}}}
        }
        result = ConfigLoader.deep_merge(base, override)
        assert (
            result["privateai"]["config"]["entity_detection"]["return_entity"] is True
        )
        assert (
            result["privateai"]["config"]["entity_detection"]["accuracy"] == "standard"
        )

    def test_does_not_mutate_base(self):
        base = {"a": {"x": 1}}
        override = {"a": {"x": 2}}
        ConfigLoader.deep_merge(base, override)
        assert base["a"]["x"] == 1

    def test_empty_override_returns_base(self):
        base = {"a": 1, "b": 2}
        result = ConfigLoader.deep_merge(base, {})
        assert result == base

    def test_empty_base_returns_override(self):
        override = {"a": 1}
        result = ConfigLoader.deep_merge({}, override)
        assert result == override


class TestLoadMerged:
    """Tests for ConfigLoader.load_merged"""

    def _make_yaml_loader(self, files: dict[str, str]):
        """Return a patched ConfigLoader whose open() reads from the given dict."""

        def fake_open(path, *args, **kwargs):
            class FakeFile:
                def __init__(self, content):
                    self._content = content

                def read(self):
                    return self._content

                def __enter__(self):
                    return self

                def __exit__(self, *_):
                    pass

            return FakeFile(files[path])

        return fake_open

    def test_no_global_config_returns_pipeline_only(self):
        pipeline_yaml = textwrap.dedent("""\
            privateai:
              privateai_url: "http://dev"
              privateai_batch_size: 100
        """)
        loader = ConfigLoader()
        fake_open = self._make_yaml_loader({"/pipeline/tables.conf": pipeline_yaml})
        with patch("builtins.open", fake_open):
            result = loader.load_merged(None, "/pipeline/tables.conf", {})
        assert result["privateai"]["privateai_url"] == "http://dev"
        assert result["privateai"]["privateai_batch_size"] == 100

    def test_empty_string_global_path_skips_global(self):
        pipeline_yaml = "key: value\n"
        loader = ConfigLoader()
        fake_open = self._make_yaml_loader({"/pipeline/tables.conf": pipeline_yaml})
        with patch("builtins.open", fake_open):
            result = loader.load_merged("", "/pipeline/tables.conf", {})
        assert result == {"key": "value"}

    def test_global_config_provides_base_values(self):
        global_yaml = textwrap.dedent("""\
            privateai:
              privateai_url: "http://global"
              privateai_batch_size: 500
              privateai_max_retries: 3
        """)
        pipeline_yaml = textwrap.dedent("""\
            tables:
              - name: contacts
        """)
        loader = ConfigLoader()
        fake_open = self._make_yaml_loader(
            {"/global.conf": global_yaml, "/pipeline/tables.conf": pipeline_yaml}
        )
        with patch("builtins.open", fake_open):
            result = loader.load_merged("/global.conf", "/pipeline/tables.conf", {})
        assert result["privateai"]["privateai_url"] == "http://global"
        assert result["privateai"]["privateai_batch_size"] == 500
        assert result["tables"][0]["name"] == "contacts"

    def test_pipeline_overrides_global_on_conflict(self):
        global_yaml = textwrap.dedent("""\
            privateai:
              privateai_url: "http://global"
              privateai_batch_size: 500
        """)
        pipeline_yaml = textwrap.dedent("""\
            privateai:
              privateai_batch_size: 100
        """)
        loader = ConfigLoader()
        fake_open = self._make_yaml_loader(
            {"/global.conf": global_yaml, "/pipeline/tables.conf": pipeline_yaml}
        )
        with patch("builtins.open", fake_open):
            result = loader.load_merged("/global.conf", "/pipeline/tables.conf", {})
        assert result["privateai"]["privateai_url"] == "http://global"
        assert result["privateai"]["privateai_batch_size"] == 100

    def test_substitutions_applied_to_both_configs(self):
        global_yaml = "monitoring:\n  env: ${env}\n"
        pipeline_yaml = "privateai:\n  privateai_url: ${privateai_url}\n"
        loader = ConfigLoader()
        fake_open = self._make_yaml_loader(
            {"/global.conf": global_yaml, "/pipeline/tables.conf": pipeline_yaml}
        )
        subs = {"env": "stage", "privateai_url": "http://stage-ai"}
        with patch("builtins.open", fake_open):
            result = loader.load_merged("/global.conf", "/pipeline/tables.conf", subs)
        assert result["monitoring"]["env"] == "stage"
        assert result["privateai"]["privateai_url"] == "http://stage-ai"

    def test_pipeline_entity_type_list_replaces_global_list(self):
        """A pipeline's entity_types list must fully replace the global default."""
        global_yaml = textwrap.dedent("""\
            privateai:
              privateai_config:
                entity_detection:
                  entity_types:
                    - type: ENABLE
                      value: [NAME, EMAIL]
        """)
        pipeline_yaml = textwrap.dedent("""\
            privateai:
              privateai_config:
                entity_detection:
                  entity_types:
                    - type: ENABLE
                      value: [SSN]
        """)
        loader = ConfigLoader()
        fake_open = self._make_yaml_loader(
            {"/global.conf": global_yaml, "/pipeline/tables.conf": pipeline_yaml}
        )
        with patch("builtins.open", fake_open):
            result = loader.load_merged("/global.conf", "/pipeline/tables.conf", {})
        entity_types = result["privateai"]["privateai_config"]["entity_detection"][
            "entity_types"
        ]
        assert len(entity_types) == 1
        assert entity_types[0]["value"] == ["SSN"]
