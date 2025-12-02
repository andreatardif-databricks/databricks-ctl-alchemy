"""
Configuration dataclass for DLT pipeline
"""
from dataclasses import dataclass, field
from typing import List, Dict, Any, Optional
import yaml
from config.specs.kafka_spec import KafkaSpec
from config.specs.json_spec import JSONSpec
from config.spec_factory import create_spec


@dataclass
class PipelineConfig:
    """Structured configuration for DLT pipeline execution"""

    # Table configuration
    table: str

    # Pipeline-level configuration
    catalog: Optional[str] = ""
    schema: Optional[str] = ""
    table_properties: Dict[str, Any] = field(default_factory=dict)
    table_schema: Optional[str] = None

    # Loader configuration
    loader: str = "merge"
    loader_config: Dict[str, Any] = field(default_factory=dict)

    # Reader configuration - simplified to just the type name
    reader: str = ""

    # Source path for readers that need it
    source_path: str = ""

    # Additional properties for specific sources
    otherproperties: Dict[str, Any] = field(default_factory=dict)

    # Kafka-specific configuration (derived from otherproperties)
    kafka_spec: Optional[KafkaSpec] = None

    # JSON-specific configuration (derived from otherproperties)
    json_spec: Optional[JSONSpec] = None

    # Transformer configuration
    transformers: List[str] = field(default_factory=list)

    # CDC/Merge configuration
    primary_keys: List[str] = field(default_factory=list)
    sequence_by: List[str] = field(default_factory=list)

    # Additional configuration
    metadata: Dict[str, Any] = field(default_factory=dict)
    spark: Optional[Any] = None  # SparkSession

    @classmethod
    def from_yaml(cls, yaml_path: str, catalog: str = "", schema: str = "", spark: Any = None) -> 'PipelineConfig':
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
        with open(yaml_path, 'r') as f:
            config = yaml.safe_load(f)
        
        reader = config.get('reader', '')
        otherproperties = config.get('otherproperties', {})
        
        # Use spec factory to create source-specific spec
        source_spec = create_spec(reader, otherproperties)
        
        # Maintain backward compatibility with old json_spec/kafka_spec fields
        json_spec = source_spec if isinstance(source_spec, JSONSpec) else None
        kafka_spec = source_spec if isinstance(source_spec, KafkaSpec) else None
        
        return cls(
            catalog=catalog,
            schema=schema,
            table=config.get('table', ''),
            table_properties=config.get('table_properties', {}),
            table_schema=config.get('table_schema'),
            loader=config.get('loader', 'merge'),
            loader_config=config.get('loader_config', {}),
            reader=reader,
            source_path=config.get('source_path', ''),
            otherproperties=otherproperties,
            kafka_spec=kafka_spec,
            json_spec=json_spec,
            transformers=config.get('transformers', []),
            primary_keys=config.get('primary_keys', []),
            sequence_by=config.get('sequence_by', []),
            metadata=config.get('metadata', {}),
            spark=spark
        )

    @classmethod
    def from_dict(cls, config: dict, catalog: str = "", schema: str = "", spark: Any = None) -> 'PipelineConfig':
        """Create PipelineConfig from dictionary"""
        reader = config.get('reader', '')
        otherproperties = config.get('otherproperties', {})
        
        # Create KafkaSpec if reader is kafka and kafka config exists
        kafka_spec = None
        if reader == 'kafka' and 'kafka' in otherproperties:
            kafka_config = otherproperties['kafka']
            kafka_spec = KafkaSpec(
                bootstrap_servers=kafka_config.get('bootstrap_servers', ["localhost:9092"]),
                topic=kafka_config.get('topic', ''),
                group_id=kafka_config.get('group_id', 'dlt-consumer'),
                auto_offset_reset=kafka_config.get('auto_offset_reset', 'earliest'),
                enable_auto_commit=kafka_config.get('enable_auto_commit', False),
                value_deserializer=kafka_config.get('value_deserializer', 'json'),
                key_deserializer=kafka_config.get('key_deserializer'),
                security_protocol=kafka_config.get('security_protocol', 'PLAINTEXT'),
                sasl_mechanism=kafka_config.get('sasl_mechanism'),
                sasl_username=kafka_config.get('sasl_username'),
                sasl_password=kafka_config.get('sasl_password')
            )
        
        # Create JSONSpec if reader is json and json config exists
        json_spec = None
        if reader.lower() == 'json' and 'json' in otherproperties:
            json_config = otherproperties['json']
            json_spec = JSONSpec(
                options=json_config.get('options', {})
            )
        
        return cls(
            catalog=catalog,
            schema=schema,
            table=config.get('table', ''),
            table_properties=config.get('table_properties', {}),
            table_schema=config.get('table_schema'),
            loader=config.get('loader', 'merge'),
            loader_config=config.get('loader_config', {}),
            reader=reader,
            source_path=config.get('source_path', ''),
            otherproperties=otherproperties,
            kafka_spec=kafka_spec,
            json_spec=json_spec,
            transformers=config.get('transformers', []),
            primary_keys=config.get('primary_keys', []),
            sequence_by=config.get('sequence_by', []),
            metadata=config.get('metadata', {}),
            spark=spark
        )