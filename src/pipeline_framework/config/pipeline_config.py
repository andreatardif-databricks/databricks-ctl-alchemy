"""
Configuration dataclass for DLT pipeline
"""

import warnings
from dataclasses import dataclass, field
from typing import Any

try:
    # When imported from within pipeline_framework
    from config.config_loader import ConfigLoader
    from config.config_merger import ConfigMerger
    from config.source_path_builder import SourcePathBuilder
    from config.spec_factory import create_spec
    from config.specs.json_spec import JSONSpec
    from config.table_name_resolver import TableNameResolver
except ImportError:
    # When imported as a package
    from .config_loader import ConfigLoader
    from .config_merger import ConfigMerger
    from .source_path_builder import SourcePathBuilder
    from .spec_factory import create_spec
    from .specs.json_spec import JSONSpec
    from .table_name_resolver import TableNameResolver


@dataclass
class PipelineConfig:
    """Structured configuration for DLT pipeline execution"""

    # Table configuration
    table: str

    # default redaction value
    default_redaction_value: str = ""

    # Pipeline-level configuration
    catalog: str | None = ""
    schema: str | None = ""
    table_properties: dict[str, Any] = field(default_factory=dict)
    table_schema: str | None = None

    # Loader configuration
    loader: str = "merge"
    loader_config: dict[str, Any] = field(default_factory=dict)

    # Reader configuration - simplified to just the type name
    reader: str = ""

    # Source path for readers that need it
    source_path: str = ""

    # Additional properties for specific sources
    otherproperties: dict[str, Any] = field(default_factory=dict)

    # JSON-specific configuration (derived from otherproperties)
    json_spec: JSONSpec | None = None

    # Transformer configuration
    transformers: list[str] = field(default_factory=list)
    type_cast_config: dict[str, str] = field(default_factory=dict)
    batch_privateai_scrubber: dict[str, Any] = field(default_factory=dict)
    redaction_config: list[Any] = field(default_factory=list)
    phone_trim_config: dict[str, any] = field(default_factory=dict)
    vrd_filter_config: list[Any] = field(default_factory=list)

    # CDC/Merge configuration
    primary_keys: list[str] = field(default_factory=list)
    sequence_by: list[str] = field(default_factory=list)
    read_change_feed: bool = (
        False  # Enable CDF reading for sources with MERGE operations
    )

    # AUTO CDC parameters for dp.create_auto_cdc_flow()
    apply_as_truncates: str | None = (
        None  # Expression to identify truncate operations (optional)
    )
    except_column_list: list[str] = field(
        default_factory=list
    )  # Columns to exclude from target table (e.g., CDF metadata)
    stored_as_scd_type: int = 1  # SCD Type: 1 (default) or 2

    # Additional configuration
    metadata: dict[str, Any] = field(default_factory=dict)
    spark: Any | None = None  # SparkSession

    def __post_init__(self) -> None:
        self._validate_required_reader_and_loader()
        self._warn_for_inconsistent_redaction_conditions()

    def _validate_required_reader_and_loader(self) -> None:
        if not self.reader:
            msg = f"Table '{self.table}' must specify a reader."
            raise ValueError(msg)
        if not self.loader:
            msg = f"Table '{self.table}' must specify a loader."
            raise ValueError(msg)

    def _warn_for_inconsistent_redaction_conditions(self) -> None:
        for redaction_entry in self.redaction_config:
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
                left_norm = self._extract_condition(left)
                right_norm = self._extract_condition(right)

                issues: list[str] = []
                if not left_norm["has_trim"] or not right_norm["has_trim"]:
                    issues.append("trim() must be applied on both sides")

                left_case = (
                    "lower"
                    if left_norm["has_lower"]
                    else "upper"
                    if left_norm["has_upper"]
                    else None
                )
                right_case = (
                    "lower"
                    if right_norm["has_lower"]
                    else "upper"
                    if right_norm["has_upper"]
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

    @staticmethod
    def _extract_condition(expr: str) -> dict[str, bool]:
        expr = expr.lower()
        return {
            "has_trim": "trim(" in expr,
            "has_lower": "lower(" in expr,
            "has_upper": "upper(" in expr,
        }

    @classmethod
    def from_unified_yaml(
        cls,
        yaml_path: str,
        table_name: str,
        layer: str,
        env: str = "dev",
        catalog: str = "",
        schema: str = "",
        user_prefix: str | None = None,
        spark: Any = None,
    ) -> "PipelineConfig":
        """
        Create PipelineConfig from unified multi-table YAML configuration.

        This method handles the unified tables.yml format used by pipeline_entry.py,
        which defines multiple tables with layer-specific configurations (bronze/silver).
        It integrates the helper modules (ConfigLoader, TableNameResolver, etc.) to
        build a complete PipelineConfig directly.

        Args:
            yaml_path: Path to unified YAML configuration file
            table_name: Name of the table to build config for
            layer: Layer name ('bronze', 'silver', etc.)
            env: Environment name for variable substitution (default: 'dev')
            catalog: Optional catalog name override
            schema: Optional schema name override
            user_prefix: Optional user prefix for table names (local deployments)
            spark: Optional SparkSession

        Returns:
            PipelineConfig instance with all settings resolved

        Raises:
            ValueError: If table_name not found in configuration
        """
        # Load YAML with environment variable substitution
        loader = ConfigLoader()
        config = loader.load_and_substitute(yaml_path, {"env": env})

        # Find the table definition
        tables = config.get("tables", [])
        table_names = [
            table_config.get("table")
            for table_config in tables
            if isinstance(table_config, dict)
        ]
        duplicate_table_names = {
            table_name
            for table_name in table_names
            if table_names.count(table_name) > 1
        }
        if duplicate_table_names:
            msg = f"Duplicate table names detected: {sorted(duplicate_table_names)}"
            raise ValueError(msg)
        table_def = next((t for t in tables if t["table"] == table_name), None)

        if table_def is None:
            available_tables = [t["table"] for t in tables]
            msg = (
                f"Table '{table_name}' not found in {yaml_path}. "
                f"Available tables: {available_tables}"
            )
            raise ValueError(msg)

        defaults = config.get("layer_defaults", {})
        bronze_identity_def = (defaults.get("bronze", {}) or {}).get("identity")
        silver_identity_def = (defaults.get("silver", {}) or {}).get("identity")
        if table_def.get("identity") is None and (
            not bronze_identity_def or not silver_identity_def
        ):
            warnings.warn(
                f"Table '{table_def.get('table')}' relies on defaults for identity, "
                "but one of the layer defaults is missing 'identity'.",
                stacklevel=2,
            )

        # Get layer-specific configurations
        layer_defaults = config.get("layer_defaults", {}).get(layer, {})
        layer_config = table_def.get(layer, {})

        # Initialize helper modules
        name_resolver = TableNameResolver()
        path_builder = SourcePathBuilder()
        merger = ConfigMerger()

        # Build table name with optional user prefix
        original_table_name = table_def["table"]
        resolved_table_name = name_resolver.apply_user_prefix(
            original_table_name, user_prefix
        )

        # Merge configurations with proper precedence
        merged_config = merger.merge_with_defaults(layer_config, layer_defaults)

        # Build source path
        source_path = path_builder.build_source_path(
            layer=layer,
            table_name=resolved_table_name,
            layer_config=layer_config,
            layer_defaults=layer_defaults,
            original_table_name=original_table_name,
        )

        # Resolve primary keys with precedence
        primary_keys = merger.resolve_primary_keys(
            table_def, layer_config, layer_defaults
        )

        # Resolve and normalize sequence_by
        sequence_by = merger.resolve_sequence_by(table_def)

        # Handle transformers_extend: merge with defaults
        if "transformers_extend" in layer_config:
            default_transformers = merged_config.get("transformers", [])
            extended_transformers = layer_config["transformers_extend"]
            transformers = merger.merge_transformers(
                default_transformers, extended_transformers
            )
        else:
            transformers = merged_config.get("transformers", [])

        # Handle global PrivateAI configuration merging for silver layer
        privateai_config = config.get("privateai", {})
        batch_privateai_scrubber = merged_config.get("batch_privateai_scrubber", {})

        if (
            layer == "silver"
            and privateai_config
            and "batch_privateai_scrubber" in transformers
        ):
            table_scrubber_cfg = layer_config.get("batch_privateai_scrubber", {})
            batch_privateai_scrubber = merger.merge_transformer_config(
                privateai_config,
                table_scrubber_cfg,
                "batch_privateai_scrubber",
                layer,
            )

        # Record layer in metadata
        metadata = merged_config.get("metadata", {})
        metadata["layer"] = layer

        # Get reader and handle source-specific specs
        reader = merged_config.get("reader", "")
        otherproperties = merged_config.get("otherproperties", {})

        # Use spec factory to create source-specific spec
        source_spec = create_spec(reader, otherproperties)

        # Maintain backward compatibility with old json_spec field
        json_spec = source_spec if isinstance(source_spec, JSONSpec) else None

        # Build and return PipelineConfig
        return cls(
            catalog=catalog,
            schema=schema,
            table=resolved_table_name,
            table_properties=merged_config.get("table_properties", {}),
            table_schema=merged_config.get("table_schema"),
            loader=merged_config.get("loader", "merge"),
            loader_config=merged_config.get("loader_config", {}),
            reader=reader,
            source_path=source_path,
            default_redaction_value=merged_config.get("default_redaction_value", ""),
            otherproperties=otherproperties,
            json_spec=json_spec,
            transformers=transformers,
            type_cast_config=merged_config.get("type_cast", {}),
            batch_privateai_scrubber=batch_privateai_scrubber,
            redaction_config=merged_config.get("redaction", []),
            phone_trim_config=merged_config.get("phone_trim", {}),
            vrd_filter_config=merged_config.get("vrd_filter", []),
            primary_keys=primary_keys,
            sequence_by=sequence_by,
            read_change_feed=merged_config.get("read_change_feed", False),
            apply_as_truncates=merged_config.get("apply_as_truncates"),
            except_column_list=merged_config.get("except_column_list", []),
            stored_as_scd_type=merged_config.get("stored_as_scd_type", 1),
            metadata=metadata,
            spark=spark,
        )
