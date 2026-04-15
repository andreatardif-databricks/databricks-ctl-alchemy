"""
Configuration dataclass for DLT pipeline
"""

import warnings
from dataclasses import dataclass, field
from typing import Any

from databricks.sdk.runtime import dbutils

try:
    # When imported from within pipeline_framework
    from config.config_loader import ConfigLoader
    from config.config_merger import ConfigMerger
    from config.pipeline_config_validation import (
        validate_required_reader_and_loader,
        warn_for_inconsistent_redaction_conditions,
    )
    from config.source_path_builder import SourcePathBuilder
    from config.spec_factory import create_spec
    from config.specs.json_spec import JSONSpec
    from config.specs.parquet_spec import ParquetSpec
    from config.table_name_resolver import TableNameResolver
except ImportError:
    # When imported as a package
    from .config_loader import ConfigLoader
    from .config_merger import ConfigMerger
    from .pipeline_config_validation import (
        validate_required_reader_and_loader,
        warn_for_inconsistent_redaction_conditions,
    )
    from .source_path_builder import SourcePathBuilder
    from .spec_factory import create_spec
    from .specs.json_spec import JSONSpec
    from .specs.parquet_spec import ParquetSpec
    from .table_name_resolver import TableNameResolver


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

    # Reader configuration - simplified to just the type name
    reader: str = ""
    reader_type: str = ""

    # Source path for readers that need it
    source_path: str = ""

    # Decryption Configuration
    decrypt_config: dict[str, Any] = field(default_factory=dict)

    # Additional properties for specific sources
    otherproperties: dict[str, Any] = field(default_factory=dict)

    # JSON-specific configuration (derived from otherproperties)
    json_spec: JSONSpec | None = None

    # Parquet-specific configuration (derived from otherproperties)
    parquet_spec: ParquetSpec | None = None

    # History (initial load) configuration
    use_history: bool = False
    hist_path: str = ""
    hist_reader: str = "parquet"

    # Transformer configuration
    transformers: list[str] = field(default_factory=list)
    type_cast: dict[str, str] = field(default_factory=dict)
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
    strict_validation: bool = False

    # ------------------------------------------------------------------
    # Monitoring configuration (optional)
    monitoring_enabled: bool = False
    monitoring_labels: dict[str, str] = field(default_factory=dict)
    monitoring_client: Any | None = None  # instantiated client or None

    def __post_init__(self) -> None:
        if not self.reader and self.reader_type:
            self.reader = self.reader_type
        if not self.type_cast_config and self.type_cast:
            self.type_cast_config = self.type_cast

        validate_required_reader_and_loader(
            self.table,
            self.reader,
            self.loader,
            enforce=self.strict_validation,
        )
        warn_for_inconsistent_redaction_conditions(self.redaction_config)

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
        encryption_key_secret_arn: str | None = None,
        aws_region: str | None = None,
        redpanda_account_env: str = "preprod",
        global_config_path: str | None = None,
        privateai_url: str | None = None,
        privateai_batch_size: str | None = None,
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
            affiliate_suffix: Affiliate-specific suffix for partitioned table names
                             (e.g. 'ctl' for prod/stage, 'dedryrun' for dev).
                             If None, ${affiliate_suffix} placeholders will not be substituted.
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
        if encryption_key_secret_arn is not None:
            substitutions["encryption_key_secret_arn"] = encryption_key_secret_arn
        if aws_region is not None:
            substitutions["aws_region"] = aws_region
        substitutions["redpanda_account_env"] = redpanda_account_env
        if privateai_url is not None:
            substitutions["privateai_url"] = privateai_url
        if privateai_batch_size is not None:
            substitutions["privateai_batch_size"] = privateai_batch_size

        config = loader.load_merged(global_config_path, yaml_path, substitutions)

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
        parquet_spec = source_spec if isinstance(source_spec, ParquetSpec) else None

        # History (initial load) configuration
        use_history = merged_config.get("use_history", False)
        hist_path = merged_config.get("hist_path", None)
        hist_reader = merged_config.get("hist_reader", None)

        source_catalog = merged_config.get("source_catalog", "")
        source_schema = merged_config.get("source_schema", "")
        target_catalog = merged_config.get("target_catalog", "")
        target_schema = merged_config.get("target_schema", "")

        # Build and return PipelineConfig
        pc = cls(
            source_catalog=source_catalog,
            source_schema=source_schema,
            target_catalog=target_catalog,
            target_schema=target_schema,
            table=resolved_table_name,
            table_properties=merged_config.get("table_properties", {}),
            table_schema=merged_config.get("table_schema"),
            loader=merged_config.get("loader", "merge"),
            loader_config=merged_config.get("loader_config", {}),
            reader=reader,
            source_path=source_path,
            default_redaction_value=merged_config.get("default_redaction_value", ""),
            otherproperties=otherproperties,
            decrypt_config=merged_config.get("decryption", ""),
            json_spec=json_spec,
            parquet_spec=parquet_spec,
            use_history=use_history,
            hist_path=hist_path,
            hist_reader=hist_reader,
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
            strict_validation=True,
        )

        # configure monitoring fields after object creation
        monitoring_cfg = config.get("monitoring", {}) or {}
        if monitoring_cfg.get("enabled"):
            pc.monitoring_enabled = True
            pc.monitoring_labels = monitoring_cfg.get("labels", {})
            # Ensure the pipeline layer is included in monitoring labels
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
        else:
            pc.monitoring_enabled = False
            pc.monitoring_client = None

        return pc
