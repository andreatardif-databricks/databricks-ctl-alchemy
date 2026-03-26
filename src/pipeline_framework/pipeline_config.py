"""
Pipeline configuration: dataclass + builder.

Consolidates what was previously spread across 8 files:
config_loader, config_merger, source_path_builder, table_name_resolver,
spec_factory, json_spec, pipeline_config_validation, and pipeline_config.
"""

import logging
import warnings
from dataclasses import dataclass, field
from typing import Any

import yaml
from databricks.sdk.runtime import dbutils

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# JSONSpec — kept as dataclass because tests and readers reference it
# ---------------------------------------------------------------------------


@dataclass
class JSONSpec:
    """JSON source specification for cloudFiles Auto Loader"""

    options: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_config(cls, otherproperties: dict) -> "JSONSpec":
        json_config = otherproperties.get("json", {})
        options = json_config.get("options", {})
        return cls(options=options)


# ---------------------------------------------------------------------------
# Validation helpers (private)
# ---------------------------------------------------------------------------


def _validate_required_reader_and_loader(table: str, reader: str, loader: str) -> None:
    if not reader:
        raise ValueError(f"Table '{table}' must specify a reader.")
    if not loader:
        raise ValueError(f"Table '{table}' must specify a loader.")


def _warn_for_inconsistent_redaction_conditions(redaction_config: list[Any]) -> None:
    for redaction_entry in redaction_config:
        if not isinstance(redaction_entry, dict):
            continue

        for redaction_field, rule in redaction_entry.items():
            if not isinstance(rule, dict):
                continue

            condition = rule.get("condition")
            if not isinstance(condition, str):
                continue

            if condition.count("==") != 1 or "f.col" not in condition.lower():
                continue

            left, right = condition.split("==", 1)
            left_flags = _extract_condition_flags(left)
            right_flags = _extract_condition_flags(right)

            issues: list[str] = []
            if not left_flags["has_trim"] or not right_flags["has_trim"]:
                issues.append("trim() must be applied on both sides")

            left_case = (
                "lower"
                if left_flags["has_lower"]
                else "upper"
                if left_flags["has_upper"]
                else None
            )
            right_case = (
                "lower"
                if right_flags["has_lower"]
                else "upper"
                if right_flags["has_upper"]
                else None
            )

            if not left_case or not right_case:
                issues.append(
                    "case normalization (lower/upper) must be applied on both sides"
                )
            elif left_case != right_case:
                issues.append(
                    f"case normalization mismatch: left uses {left_case}(), right uses {right_case}()"
                )

            if issues:
                warnings.warn(
                    f"Redaction string comparison for '{redaction_field}' is not consistently normalized: "
                    + "; ".join(issues)
                    + f". Condition: {condition}",
                    stacklevel=2,
                )


def _extract_condition_flags(expression: str) -> dict[str, bool]:
    expression = expression.lower()
    return {
        "has_trim": "trim(" in expression,
        "has_lower": "lower(" in expression,
        "has_upper": "upper(" in expression,
    }


# ---------------------------------------------------------------------------
# YAML loading (was ConfigLoader)
# ---------------------------------------------------------------------------


def load_yaml_with_substitutions(
    config_path: str, substitutions: dict[str, str]
) -> dict[str, Any]:
    """Load a YAML file and apply ${var} substitutions."""
    with open(config_path) as f:
        content = f.read()
    for var_name, var_value in substitutions.items():
        if var_value is not None:
            content = content.replace(f"${{{var_name}}}", var_value)
    return yaml.safe_load(content)


# ---------------------------------------------------------------------------
# PipelineConfig
# ---------------------------------------------------------------------------


@dataclass
class PipelineConfig:
    """Structured configuration for DLT pipeline execution"""

    # Table configuration
    table: str

    # default redaction value
    default_redaction_value: str = ""

    # Pipeline-level configuration
    source_catalog: str | None = ""
    source_schema: str | None = ""
    target_catalog: str | None = ""
    target_schema: str | None = ""
    table_properties: dict[str, Any] = field(default_factory=dict)
    table_schema: str | None = None

    # Loader configuration
    loader: str = "merge"
    loader_config: dict[str, Any] = field(default_factory=dict)

    # Reader configuration
    reader: str = ""
    reader_type: str = ""  # Alias for reader (backward compat)

    # Source path for readers that need it
    source_path: str = ""

    # Additional properties for specific sources
    otherproperties: dict[str, Any] = field(default_factory=dict)

    # JSON-specific configuration (derived from otherproperties)
    json_spec: JSONSpec | None = None

    # Transformer configuration
    transformers: list[str] = field(default_factory=list)
    type_cast: dict[str, str] = field(
        default_factory=dict
    )  # Alias for type_cast_config
    type_cast_config: dict[str, str] = field(default_factory=dict)
    batch_privateai_scrubber: dict[str, Any] = field(default_factory=dict)
    redaction_config: list[Any] = field(default_factory=list)
    phone_trim_config: dict[str, any] = field(default_factory=dict)
    vrd_filter_config: list[Any] = field(default_factory=list)

    # CDC/Merge configuration
    primary_keys: list[str] = field(default_factory=list)
    sequence_by: list[str] = field(default_factory=list)
    read_change_feed: bool = False

    # AUTO CDC parameters
    apply_as_truncates: str | None = None
    except_column_list: list[str] = field(default_factory=list)
    stored_as_scd_type: int = 1

    # Additional configuration
    metadata: dict[str, Any] = field(default_factory=dict)
    spark: Any | None = None
    strict_validation: bool = False

    # Monitoring configuration (optional)
    monitoring_enabled: bool = False
    monitoring_labels: dict[str, str] = field(default_factory=dict)
    monitoring_client: Any | None = None

    def __post_init__(self) -> None:
        # Backward-compatible aliases
        if not self.reader and self.reader_type:
            self.reader = self.reader_type
        if not self.type_cast_config and self.type_cast:
            self.type_cast_config = self.type_cast

        if self.strict_validation:
            _validate_required_reader_and_loader(self.table, self.reader, self.loader)
        _warn_for_inconsistent_redaction_conditions(self.redaction_config)

    @classmethod
    def from_unified_yaml(
        cls,
        yaml_path: str,
        table_name: str,
        layer: str,
        env: str = "dev",
        bundle_env: str = "dev",
        affiliate_suffix: str | None = None,
        workspace: str | None = None,
        user_prefix: str | None = None,
        spark: Any = None,
        service_credential_name: str | None = None,
        datadog_secret_arn: str | None = None,
        aws_region: str | None = None,
    ) -> "PipelineConfig":
        """
        Create PipelineConfig from unified multi-table YAML configuration.

        Loads the YAML, finds the table definition, merges layer defaults
        with table-level overrides, and builds the config in one pass.
        """
        # --- Load YAML with substitutions ---
        substitutions: dict[str, str] = {
            "env": env,
            "bundle_env": bundle_env,
            "affiliate_suffix": affiliate_suffix,
        }
        if workspace is not None:
            substitutions["workspace"] = workspace
        if service_credential_name is not None:
            substitutions["service_credential_name"] = service_credential_name
        if datadog_secret_arn is not None:
            substitutions["datadog_secret_arn"] = datadog_secret_arn
        if aws_region is not None:
            substitutions["aws_region"] = aws_region

        config = load_yaml_with_substitutions(yaml_path, substitutions)

        # --- Find the table definition ---
        tables = config.get("tables", [])
        table_names = [t.get("table") for t in tables if isinstance(t, dict)]
        duplicate_table_names = {n for n in table_names if table_names.count(n) > 1}
        if duplicate_table_names:
            raise ValueError(
                f"Duplicate table names detected: {sorted(duplicate_table_names)}"
            )

        table_def = next((t for t in tables if t["table"] == table_name), None)
        if table_def is None:
            available = [t["table"] for t in tables]
            raise ValueError(
                f"Table '{table_name}' not found in {yaml_path}. "
                f"Available tables: {available}"
            )

        # --- Warn on missing identity defaults ---
        defaults = config.get("layer_defaults", {})
        bronze_identity = (defaults.get("bronze", {}) or {}).get("identity")
        silver_identity = (defaults.get("silver", {}) or {}).get("identity")
        if table_def.get("identity") is None and (
            not bronze_identity or not silver_identity
        ):
            warnings.warn(
                f"Table '{table_def.get('table')}' relies on defaults for identity, "
                "but one of the layer defaults is missing 'identity'.",
                stacklevel=2,
            )

        # --- Merge layer defaults with table overrides ---
        layer_defaults = config.get("layer_defaults", {}).get(layer, {}) or {}
        layer_config = table_def.get(layer, {}) or {}

        # Merge: start with defaults, overlay table-specific values
        skip_keys = {
            "source_path",
            "transformers_extend",
            "primary_keys",
            "sequence_by",
            "identity",
        }
        merged = dict(layer_defaults)
        for key, value in layer_config.items():
            if key not in skip_keys:
                merged[key] = value

        # --- Resolve table name (apply user prefix) ---
        original_table_name = table_def["table"]
        resolved_table_name = (
            f"{user_prefix}{original_table_name}"
            if user_prefix
            else original_table_name
        )

        # --- Build source path ---
        if "source_path" in layer_config:
            source_path = layer_config["source_path"]
        elif layer == "bronze":
            source_prefix = layer_defaults.get("source_prefix", "")
            source_path = f"{source_prefix}{original_table_name}"
        elif layer == "silver":
            src_catalog = layer_defaults.get("source_catalog", "")
            src_schema = layer_defaults.get("source_schema", "")
            source_path = f"{src_catalog}.{src_schema}.{resolved_table_name}"
        else:
            logger.warning(
                "No source_path provided for layer '%s', table '%s'",
                layer,
                resolved_table_name,
            )
            source_path = ""

        # --- Resolve primary keys (identity) with precedence ---
        # Use key existence (not truthiness) so identity: [] is respected
        if "identity" in table_def:
            primary_keys = table_def["identity"]
        elif "identity" in layer_config:
            primary_keys = layer_config["identity"]
        elif "identity" in layer_defaults:
            primary_keys = layer_defaults["identity"]
        else:
            primary_keys = []

        # --- Resolve sequence_by (normalize str -> list) ---
        seq_val = table_def.get("sequence_by", [])
        sequence_by = [seq_val] if isinstance(seq_val, str) else seq_val

        # --- Resolve transformers (handle transformers_extend) ---
        if "transformers_extend" in layer_config:
            base = merged.get("transformers", [])
            extend = layer_config["transformers_extend"]
            # Deduplicated merge preserving order
            seen = set(base)
            transformers = list(base) + [t for t in extend if t not in seen]
        else:
            transformers = merged.get("transformers", [])

        # --- Handle global PrivateAI configuration ---
        privateai_config = config.get("privateai", {})
        batch_privateai_scrubber = merged.get("batch_privateai_scrubber", {})

        if (
            layer == "silver"
            and privateai_config
            and "batch_privateai_scrubber" in transformers
        ):
            table_scrubber_cfg = layer_config.get("batch_privateai_scrubber", {})
            batch_privateai_scrubber = dict(privateai_config)
            batch_privateai_scrubber.update(table_scrubber_cfg)

        # --- Build reader spec ---
        reader = merged.get("reader", "")
        otherproperties = merged.get("otherproperties", {})
        json_spec = (
            JSONSpec.from_config(otherproperties) if reader.lower() == "json" else None
        )

        # --- Record layer in metadata ---
        metadata = merged.get("metadata", {})
        metadata["layer"] = layer

        # --- Build PipelineConfig ---
        pc = cls(
            source_catalog=merged.get("source_catalog", ""),
            source_schema=merged.get("source_schema", ""),
            target_catalog=merged.get("target_catalog", ""),
            target_schema=merged.get("target_schema", ""),
            table=resolved_table_name,
            table_properties=merged.get("table_properties", {}),
            table_schema=merged.get("table_schema"),
            loader=merged.get("loader", "merge"),
            loader_config=merged.get("loader_config", {}),
            reader=reader,
            source_path=source_path,
            default_redaction_value=merged.get("default_redaction_value", ""),
            otherproperties=otherproperties,
            json_spec=json_spec,
            transformers=transformers,
            type_cast_config=merged.get("type_cast", {}),
            batch_privateai_scrubber=batch_privateai_scrubber,
            redaction_config=merged.get("redaction", []),
            phone_trim_config=merged.get("phone_trim", {}),
            vrd_filter_config=merged.get("vrd_filter", []),
            primary_keys=primary_keys,
            sequence_by=sequence_by,
            read_change_feed=merged.get("read_change_feed", False),
            apply_as_truncates=merged.get("apply_as_truncates"),
            except_column_list=merged.get("except_column_list", []),
            stored_as_scd_type=merged.get("stored_as_scd_type", 1),
            metadata=metadata,
            spark=spark,
        )

        # --- Configure monitoring ---
        monitoring_cfg = config.get("monitoring", {}) or {}
        if monitoring_cfg.get("enabled"):
            pc.monitoring_enabled = True
            pc.monitoring_labels = monitoring_cfg.get("labels", {})
            pc.monitoring_labels.setdefault("layer", layer)
            from utils.monitoring.monitoring_client import MonitoringClient

            pc.monitoring_client = MonitoringClient.from_secret_scope(
                secret_scope=monitoring_cfg.get("datadog_secret_scope"),
                secret_key=monitoring_cfg.get("datadog_secret_key"),
                datadog_secret_arn=monitoring_cfg.get("datadog_secret_arn"),
                aws_region=monitoring_cfg.get("aws_region", "us-east-1"),
                service_credential_name=monitoring_cfg.get(
                    "datadog_service_credential_name"
                ),
                dbutils=dbutils,
            )

        return pc
