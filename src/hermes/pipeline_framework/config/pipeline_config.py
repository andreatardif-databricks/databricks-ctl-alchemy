"""
PipelineConfig - Main configuration object for pipeline tables.
"""

from dataclasses import dataclass, field
from typing import Dict, Any, List, Optional
from .config_loader import ConfigLoader
from .config_merger import ConfigMerger
from .source_path_builder import SourcePathBuilder
from .table_name_resolver import TableNameResolver
from ..spec.spec_factory import create_spec


@dataclass
class PipelineConfig:
    """
    Configuration for a single table in the pipeline.
    
    This is built from unified YAML configuration files and represents
    the complete configuration for processing one table in one layer.
    """
    # Core identifiers
    table: str
    catalog: str
    schema: str
    
    # Pipeline components
    reader: str
    loader: str
    transformers: List[str] = field(default_factory=list)
    
    # Paths and sources
    source_path: str = ""
    
    # Keys and identity
    primary_keys: List[str] = field(default_factory=list)
    identity: List[str] = field(default_factory=list)
    sequence_by: List[str] = field(default_factory=list)
    
    # Reader specs
    json_spec: Optional[Any] = None
    kafka_spec: Optional[Any] = None
    
    # Schema and table properties
    table_schema: Optional[str] = None
    table_properties: Dict[str, str] = field(default_factory=dict)
    
    # CDC-specific config
    read_change_feed: bool = False
    apply_as_deletes: Optional[str] = None
    apply_as_truncates: Optional[str] = None
    except_column_list: List[str] = field(default_factory=list)
    stored_as_scd_type: int = 1
    
    # Transformer-specific configs
    type_cast_config: Dict[str, str] = field(default_factory=dict)
    redaction_config: List[Dict[str, Any]] = field(default_factory=list)
    default_redaction_value: str = "[REDACTED]"
    vrd_filter_config: List[Dict[str, str]] = field(default_factory=list)
    phone_trim_config: Dict[str, Any] = field(default_factory=dict)
    batch_privateai_scrubber: Dict[str, Any] = field(default_factory=dict)
    
    # Other properties
    otherproperties: Dict[str, Any] = field(default_factory=dict)
    
    # Metadata
    metadata: Dict[str, Any] = field(default_factory=dict)
    
    @classmethod
    def from_unified_yaml(
        cls,
        yaml_path: str,
        table_name: str,
        layer: str,
        catalog: str = "",
        schema: str = "",
        user_prefix: Optional[str] = None,
        environment: str = "dev",
        substitutions: Optional[Dict[str, str]] = None
    ) -> "PipelineConfig":
        """
        Build a PipelineConfig from a unified YAML file.
        
        Args:
            yaml_path: Path to the unified YAML configuration file
            table_name: Name of the table to configure
            layer: Layer name ("bronze" or "silver")
            catalog: Databricks catalog name
            schema: Databricks schema name
            user_prefix: Optional user identifier for prefixing table names
            environment: Environment name (dev, prod, etc.)
            substitutions: Optional environment variable substitutions
            
        Returns:
            PipelineConfig instance
        """
        # Load YAML with substitutions
        loader = ConfigLoader()
        if substitutions:
            full_config = loader.load_and_substitute(yaml_path, substitutions)
        else:
            full_config = loader.load_yaml(yaml_path)
        
        # Find the table definition
        table_def = None
        for t in full_config.get("tables", []):
            if t.get("table") == table_name:
                table_def = t
                break
        
        if not table_def:
            raise ValueError(f"Table '{table_name}' not found in configuration")
        
        # Get layer-specific configs
        layer_defaults = full_config.get("layer_defaults", {}).get(layer, {})
        layer_config = table_def.get(layer, {})
        
        # Merge configurations
        merger = ConfigMerger()
        merged = merger.merge_with_defaults(layer_config, layer_defaults)
        
        # Resolve table names
        resolver = TableNameResolver()
        original_table_name = table_def.get("table")
        resolved_table_name = resolver.apply_user_prefix(original_table_name, user_prefix)
        
        # Build source path
        path_builder = SourcePathBuilder()
        source_path = path_builder.build_source_path(
            layer=layer,
            table_name=resolved_table_name,
            original_table_name=original_table_name,
            config=merged
        )
        
        # Extract transformers
        base_transformers = merged.get("transformers", [])
        extend_transformers = layer_config.get("transformers_extend", [])
        all_transformers = merger.merge_transformers(base_transformers, extend_transformers)
        
        # Normalize sequence_by to list
        sequence_by = layer_config.get("sequence_by", [])
        if isinstance(sequence_by, str):
            sequence_by = [sequence_by]
        
        # Create specs
        reader_type = merged.get("reader", "json")
        spec = create_spec(reader_type, merged)
        json_spec = spec if reader_type.lower() == "json" else None
        kafka_spec = spec if reader_type.lower() == "kafka" else None
        
        # Apply PrivateAI merge for silver layer if applicable
        batch_privateai_config = {}
        if layer == "silver" and "batch_privateai_scrubber" in all_transformers:
            global_privateai = full_config.get("privateai", {})
            table_privateai = merged.get("batch_privateai_scrubber", {})
            batch_privateai_config = merger.merge_transformer_config(
                global_privateai, table_privateai, "batch_privateai_scrubber", layer
            )
        
        # Build PipelineConfig
        return cls(
            table=resolved_table_name,
            catalog=catalog,
            schema=schema,
            reader=reader_type,
            loader=merged.get("loader", "merge"),
            transformers=all_transformers,
            source_path=source_path,
            primary_keys=merger.resolve_primary_keys(table_def, layer_config, layer_defaults),
            identity=table_def.get("identity", []),
            sequence_by=sequence_by,
            json_spec=json_spec,
            kafka_spec=kafka_spec,
            table_schema=merged.get("table_schema"),
            table_properties=layer_config.get("table_properties", {}),
            read_change_feed=layer_config.get("read_change_feed", False),
            apply_as_deletes=layer_config.get("apply_as_deletes"),
            apply_as_truncates=layer_config.get("apply_as_truncates"),
            except_column_list=layer_config.get("except_column_list", []),
            stored_as_scd_type=layer_config.get("stored_as_scd_type", 1),
            type_cast_config=merged.get("type_cast", {}),
            redaction_config=merged.get("redaction", []),
            default_redaction_value=merged.get("default_redaction_value", "[REDACTED]"),
            vrd_filter_config=merged.get("vrd_filter", []),
            phone_trim_config=merged.get("phone_trim", {}),
            batch_privateai_scrubber=batch_privateai_config,
            otherproperties=merged.get("otherproperties", {}),
            metadata={"layer": layer}
        )
