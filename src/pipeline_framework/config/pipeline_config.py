"""
Configuration dataclass for DLT pipeline
"""

from dataclasses import dataclass, field
from typing import Any

import yaml

try:
    # When imported from within pipeline_framework
    from config.config_loader import ConfigLoader
    from config.config_merger import ConfigMerger
    from config.source_path_builder import SourcePathBuilder
    from config.spec_factory import create_spec
    from config.specs.json_spec import JSONSpec
    from config.specs.kafka_spec import KafkaSpec
    from config.table_name_resolver import TableNameResolver
except ImportError:
    # When imported as a package
    from .config_loader import ConfigLoader
    from .config_merger import ConfigMerger
    from .source_path_builder import SourcePathBuilder
    from .spec_factory import create_spec
    from .specs.json_spec import JSONSpec
    from .specs.kafka_spec import KafkaSpec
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

    # Kafka-specific configuration (derived from otherproperties)
    kafka_spec: KafkaSpec | None = None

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
        table_def = next((t for t in tables if t["table"] == table_name), None)

        if table_def is None:
            available_tables = [t["table"] for t in tables]
            msg = (
                f"Table '{table_name}' not found in {yaml_path}. "
                f"Available tables: {available_tables}"
            )
            raise ValueError(msg)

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

        # Maintain backward compatibility with old json_spec/kafka_spec fields
        json_spec = source_spec if isinstance(source_spec, JSONSpec) else None
        kafka_spec = source_spec if isinstance(source_spec, KafkaSpec) else None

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
            kafka_spec=kafka_spec,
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

    @classmethod
    def from_yaml(
        cls, yaml_path: str, catalog: str = "", schema: str = "", spark: Any = None
    ) -> "PipelineConfig":
        """
        Create PipelineConfig from YAML file.

        This is the new simplified entry point that replaces the config builder pattern.
        It directly parses YAML and delegates to spec_factory for source-specific specs.

        Args:
            yaml_path: Path to YAML configuration file
            catalog: Optional catalog name override
            schema: Optional schema name override
            spark: Optional SparkSession

        Returns:
            PipelineConfig instance with appropriate source_spec populated
        """
        with open(yaml_path) as f:
            config = yaml.safe_load(f)

        reader = config.get("reader", "")
        otherproperties = config.get("otherproperties", {})

        # Use spec factory to create source-specific spec
        source_spec = create_spec(reader, otherproperties)

        # Maintain backward compatibility with old json_spec/kafka_spec fields
        json_spec = source_spec if isinstance(source_spec, JSONSpec) else None
        kafka_spec = source_spec if isinstance(source_spec, KafkaSpec) else None

        return cls(
            catalog=catalog,
            schema=schema,
            table=config.get("table", ""),
            table_properties=config.get("table_properties", {}),
            table_schema=config.get("table_schema"),
            loader=config.get("loader", "merge"),
            loader_config=config.get("loader_config", {}),
            reader=reader,
            source_path=config.get("source_path", ""),
            default_redaction_value=config.get("default_redaction_value"),
            otherproperties=otherproperties,
            kafka_spec=kafka_spec,
            json_spec=json_spec,
            transformers=config.get("transformers", []),
            type_cast_config=config.get("type_cast", {}),
            batch_privateai_scrubber=config.get("batch_privateai_scrubber", {}),
            redaction_config=config.get("redaction", []),
            phone_trim_config=config.get("phone_trim", {}),
            vrd_filter_config=config.get("vrd_filter", []),
            primary_keys=config.get("primary_keys", []),
            sequence_by=config.get("sequence_by", []),
            read_change_feed=config.get("read_change_feed", False),
            apply_as_truncates=config.get("apply_as_truncates"),
            except_column_list=config.get("except_column_list", []),
            stored_as_scd_type=config.get("stored_as_scd_type", 1),
            metadata=config.get("metadata", {}),
            spark=spark,
        )

    @classmethod
    def from_dict(
        cls, config: dict, catalog: str = "", schema: str = "", spark: Any = None
    ) -> "PipelineConfig":
        """Create PipelineConfig from dictionary"""
        reader = config.get("reader", "")
        otherproperties = config.get("otherproperties", {})

        # Create KafkaSpec if reader is kafka and kafka config exists
        kafka_spec = None
        if reader == "kafka" and "kafka" in otherproperties:
            kafka_spec = KafkaSpec.from_config(otherproperties)

        # Create JSONSpec if reader is json and json config exists
        json_spec = None
        if reader.lower() == "json" and "json" in otherproperties:
            json_spec = JSONSpec.from_config(otherproperties)

        return cls(
            catalog=catalog,
            schema=schema,
            table=config.get("table", ""),
            table_properties=config.get("table_properties", {}),
            table_schema=config.get("table_schema"),
            loader=config.get("loader", "merge"),
            loader_config=config.get("loader_config", {}),
            reader=reader,
            source_path=config.get("source_path", ""),
            default_redaction_value=config.get("default_redaction_value"),
            otherproperties=otherproperties,
            kafka_spec=kafka_spec,
            json_spec=json_spec,
            transformers=config.get("transformers", []),
            type_cast_config=config.get("type_cast", {}),
            batch_privateai_scrubber=config.get("batch_privateai_scrubber", {}),
            redaction_config=config.get("redaction", []),
            phone_trim_config=config.get("phone_trim", {}),
            vrd_filter_config=config.get("vrd_filter", []),
            primary_keys=config.get("primary_keys", []),
            sequence_by=config.get("sequence_by", []),
            read_change_feed=config.get("read_change_feed", False),
            apply_as_truncates=config.get("apply_as_truncates"),
            except_column_list=config.get("except_column_list", []),
            stored_as_scd_type=config.get("stored_as_scd_type", 1),
            metadata=config.get("metadata", {}),
            spark=spark,
        )
