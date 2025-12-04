"""
Unit tests for pipeline_entry.py configuration building
"""

import sys
from pathlib import Path
from unittest.mock import Mock

# Add src directory to path for imports
sys.path.insert(0, str(Path(__file__).parent.parent.parent / "src"))


# Mock Databricks-specific imports before importing pipeline_entry
sys.modules["pyspark.pipelines"] = Mock()
sys.modules["databricks.sdk.core"] = Mock()

from pipeline_framework.pipeline_entry import build_table_config, create_table_configs


class TestBuildTableConfig:
    """Test build_table_config function"""

    def test_identity_maps_to_primary_keys(self):
        """Test that identity from table def maps to primary_keys in config"""
        table_def = {
            "table": "test_table",
            "identity": ["id"],
            "bronze": {},
            "silver": {},
        }
        layer_defaults = {
            "reader": "json",
            "loader": "merge",
        }

        config = build_table_config(table_def, layer_defaults, "bronze")

        assert "primary_keys" in config
        assert config["primary_keys"] == ["id"]

    def test_identity_from_defaults(self):
        """Test that identity from defaults is preserved"""
        table_def = {
            "table": "test_table",
            "bronze": {},
            "silver": {},
        }
        layer_defaults = {
            "reader": "json",
            "loader": "merge",
            "identity": ["id"],
        }

        config = build_table_config(table_def, layer_defaults, "bronze")

        # Identity from defaults should be in the config as primary_keys
        assert "primary_keys" in config
        assert config["primary_keys"] == ["id"]

    def test_table_identity_overrides_defaults(self):
        """Test that table-level identity overrides defaults"""
        table_def = {
            "table": "test_table",
            "identity": ["user_id", "session_id"],
            "bronze": {},
            "silver": {},
        }
        layer_defaults = {
            "reader": "json",
            "loader": "merge",
            "identity": ["id"],
        }

        config = build_table_config(table_def, layer_defaults, "bronze")

        assert config["primary_keys"] == ["user_id", "session_id"]

    def test_sequence_by_preserved(self):
        """Test that sequence_by is preserved from table def"""
        table_def = {
            "table": "test_table",
            "identity": ["id"],
            "sequence_by": "updated_at",
            "bronze": {},
            "silver": {},
        }
        layer_defaults = {
            "reader": "json",
            "loader": "merge",
        }

        config = build_table_config(table_def, layer_defaults, "bronze")

        assert "sequence_by" in config
        assert config["sequence_by"] == ["updated_at"]

    def test_layer_config_does_not_override_identity(self):
        """Test that layer-specific config cannot override identity/primary_keys"""
        table_def = {
            "table": "test_table",
            "identity": ["id"],
            "bronze": {
                "primary_keys": ["wrong_key"],  # This should not override
            },
            "silver": {},
        }
        layer_defaults = {
            "reader": "json",
            "loader": "merge",
        }

        config = build_table_config(table_def, layer_defaults, "bronze")

        # Should still have the original identity, not the override attempt
        assert config["primary_keys"] == ["id"]

    def test_transformers_extend(self):
        """Test that transformers_extend adds to defaults"""
        table_def = {
            "table": "test_table",
            "identity": ["id"],
            "silver": {
                "transformers_extend": ["type_cast"],
            },
        }
        layer_defaults = {
            "reader": "streaming_table",
            "loader": "merge",
            "source_catalog": "ctl_dev_bronze",
            "source_schema": "chimeradb",
            "transformers": ["load_timestamp"],
        }

        config = build_table_config(table_def, layer_defaults, "silver")

        assert "transformers" in config
        assert config["transformers"] == ["load_timestamp", "type_cast"]

    def test_transformers_extend_no_duplicates(self):
        """Test that transformers_extend doesn't add duplicates"""
        table_def = {
            "table": "test_table",
            "identity": ["id"],
            "silver": {
                "transformers_extend": ["load_timestamp", "type_cast"],
            },
        }
        layer_defaults = {
            "reader": "streaming_table",
            "loader": "merge",
            "source_catalog": "ctl_dev_bronze",
            "source_schema": "chimeradb",
            "transformers": ["load_timestamp"],
        }

        config = build_table_config(table_def, layer_defaults, "silver")

        assert config["transformers"] == ["load_timestamp", "type_cast"]

    def test_merge_loader_has_primary_keys(self):
        """Test that merge loader always has primary_keys set"""
        table_def = {
            "table": "callers",
            "sequence_by": "enqueue_time",
            "bronze": {},
            "silver": {
                "transformers_extend": ["type_cast"],
                "type_cast": {"enqueue_time": "timestamp"},
            },
        }
        layer_defaults = {
            "reader": "streaming_table",
            "loader": "merge",
            "source_catalog": "ctl_dev_bronze",
            "source_schema": "chimeradb",
            "identity": ["id"],
            "transformers": ["load_timestamp"],
        }

        config = build_table_config(table_def, layer_defaults, "silver")

        # Critical assertion: merge loader must have primary_keys
        assert config["loader"] == "merge"
        assert "primary_keys" in config, "Merge loader requires primary_keys"
        assert len(config["primary_keys"]) > 0, "primary_keys cannot be empty"


class TestCreateTableConfigs:
    """Test create_table_configs function with full YAML structure"""

    def test_full_config_with_defaults(self):
        """Test parsing full config with layer defaults"""
        config = {
            "layer_defaults": {
                "bronze": {
                    "reader": "json",
                    "loader": "merge",
                    "source_prefix": "s3://test/",
                    "identity": ["id"],
                    "transformers": ["load_timestamp"],
                },
                "silver": {
                    "reader": "streaming_table",
                    "loader": "merge",
                    "source_catalog": "ctl_dev_bronze",
                    "source_schema": "chimeradb",
                    "identity": ["id"],
                    "transformers": ["load_timestamp"],
                },
            },
            "tables": [
                {
                    "table": "callers",
                    "sequence_by": "enqueue_time",
                    "bronze": {},
                    "silver": {
                        "transformers_extend": ["type_cast"],
                        "type_cast": {"enqueue_time": "timestamp"},
                    },
                },
                {
                    "table": "counselors",
                    "bronze": {},
                    "silver": {},
                },
            ],
        }

        bronze_configs = create_table_configs(config, "bronze")
        silver_configs = create_table_configs(config, "silver")

        # Both layers should have 2 tables
        assert len(bronze_configs) == 2
        assert len(silver_configs) == 2

        # All configs should have primary_keys from defaults
        for cfg in bronze_configs + silver_configs:
            assert "primary_keys" in cfg, f"Missing primary_keys in {cfg.get('table')}"
            assert cfg["primary_keys"] == ["id"]

        # Silver callers should have extended transformers
        silver_callers = next(c for c in silver_configs if c["table"] == "callers")
        assert "type_cast" in silver_callers["transformers"]
        assert "load_timestamp" in silver_callers["transformers"]

    def test_append_loader_no_primary_keys_required(self):
        """Test that append loader works without identity/primary_keys"""
        config = {
            "layer_defaults": {
                "bronze": {
                    "reader": "json",
                    "loader": "merge",
                    "identity": ["id"],  # Default has identity
                },
            },
            "tables": [
                {
                    "table": "raw_kafka",
                    "bronze": {
                        "loader": "append",
                        "reader": "kafka",
                        "identity": [],  # Explicitly empty for append
                    },
                },
            ],
        }

        bronze_configs = create_table_configs(config, "bronze")

        assert len(bronze_configs) == 1
        raw_kafka = bronze_configs[0]

        # Should use the explicit empty identity from config, not defaults
        assert raw_kafka.get("primary_keys", []) == []
        assert raw_kafka["loader"] == "append"
