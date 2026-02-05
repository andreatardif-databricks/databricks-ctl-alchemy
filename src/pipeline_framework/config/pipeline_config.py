"""
Configuration dataclass for DLT pipeline
"""

from dataclasses import dataclass, field
from typing import Any

import yaml
from config.spec_factory import create_spec
from config.specs.json_spec import JSONSpec
from config.specs.kafka_spec import KafkaSpec


@dataclass
class AlchemerAPIConfig:
    """Nested configuration for Alchemer API"""

    api_token: str | None = None
    api_secret: str | None = None
    api_base_url: str | None = None
    target_surveys: list[str] = field(default_factory=list)
    alchemer_entity: str | None = None
    schemas: dict[str, str] = field(default_factory=dict)
    api_scope: str | None = None
    api_catalog: str | None = None
    api_schema: str | None = None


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

    # -------- Alchemer Runtime (Optional) --------
    # api_token: str | None = None
    # api_secret: str | None = None
    # api_base_url: str | None = None
    target_surveys: list[str] = field(default_factory=list)
    alchemer_entity: str | None = None
    schemas: dict[str, str] = field(default_factory=dict)
    # api_scope: str | None = None
    # -------- Alchemer Runtime (Nested) --------
    api_config: AlchemerAPIConfig = field(default_factory=AlchemerAPIConfig)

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

        # 1. Extract the nested dictionary from the config source
        api_data = config.get("api_config", {})

        # 2. Initialize the AlchemerAPIConfig object
        api_config_obj = AlchemerAPIConfig(
            api_token=api_data.get("api_token"),
            api_secret=api_data.get("api_secret"),
            api_base_url=api_data.get("api_base_url"),
            target_surveys=api_data.get("target_surveys", []),
            alchemer_entity=api_data.get("alchemer_entity"),
            schemas=api_data.get("schemas", {}),
            api_scope=api_data.get("api_scope"),
            api_catalog=api_data.get("api_catalog"),
            api_schema=api_data.get("api_schema"),
        )

        return cls(
            catalog=config.get("catalog", ""),
            schema=schema,
            table=config.get("table", ""),
            table_properties=config.get("table_properties", {}),
            table_schema=config.get("table_schema"),
            loader=config.get("loader", "append"),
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
            api_config=api_config_obj,
            # api_scope=config.get("api_scope"),
            # api_token=config.get("api_token"),
            # api_secret=config.get("api_secret"),
            # api_base_url=config.get("api_base_url"),
            target_surveys=config.get("target_surveys", []),
            alchemer_entity=config.get("alchemer_entity"),
            # schema=config.get("schema", {}),
            schemas=config.get("schemas", {}),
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

        # 1. Extract the nested dictionary from the config source
        api_data = config.get("api_config", {})

        # 2. Initialize the AlchemerAPIConfig object
        api_config_obj = AlchemerAPIConfig(
            api_token=api_data.get("api_token"),
            api_secret=api_data.get("api_secret"),
            api_base_url=api_data.get("api_base_url"),
            target_surveys=api_data.get("target_surveys", []),
            alchemer_entity=api_data.get("alchemer_entity"),
            schemas=api_data.get("schemas", {}),
            api_scope=api_data.get("api_scope"),
            api_catalog=api_data.get("api_catalog"),
            api_schema=api_data.get("api_schema"),
        )

        return cls(
            catalog=config.get("catalog", ""),
            schema=schema,
            table=config.get("table", ""),
            table_properties=config.get("table_properties", {}),
            table_schema=config.get("table_schema"),
            loader=config.get("loader", "append"),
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
            # api_scope=config.get("api_scope"),
            # api_token=config.get("api_token"),
            # api_secret=config.get("api_secret"),
            # api_base_url=config.get("api_base_url"),
            target_surveys=config.get("target_surveys", []),
            alchemer_entity=config.get("alchemer_entity"),
            # schema=config.get("schema", {}),
            api_config=api_config_obj,
            schemas=config.get("schemas", {}),
            spark=spark,
        )
