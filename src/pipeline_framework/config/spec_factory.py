"""
Spec factory - creates source-specific configuration specs
Routes to appropriate spec builder based on reader type
"""

try:
    # When imported from within pipeline_framework
    from config.specs.json_spec import JSONSpec
    from config.specs.parquet_spec import ParquetSpec
except ImportError:
    # When imported as a package
    from .specs.json_spec import JSONSpec
    from .specs.parquet_spec import ParquetSpec

# Type alias for all possible specs
# currently only json and parquet specs exist
SourceSpec = JSONSpec | ParquetSpec


def create_spec(reader_type: str, otherproperties: dict) -> SourceSpec | None:
    """
    Create appropriate spec based on reader type

    Args:
        reader_type: Type of reader ('json', 'snowflake', etc.)
        otherproperties: The 'otherproperties' section from YAML config

    Returns:
        Appropriate spec instance or None if reader doesn't need spec

    Raises:
        ValueError: If spec creation fails due to invalid configuration

    Examples:
        >>> # JSON reader
        >>> spec = create_spec('json', {'json': {'options': {'multiLine': True}}})
        >>> isinstance(spec, JSONSpec)
        True

        >>> # Streaming table (no spec needed)
        >>> spec = create_spec('streaming_table', {})
        >>> spec is None
        True
    """
    reader_type = reader_type.lower()

    # Map reader types to spec builder methods
    spec_builders = {
        "json": JSONSpec.from_config,
        "parquet": ParquetSpec.from_config,
        # Future additions:
        # 'snowflake': SnowflakeSpec.from_config,
        # 'delta': DeltaSpec.from_config,
    }

    # Some readers don't need specs (e.g., 'streaming_table')
    if reader_type not in spec_builders:
        return None

    # Delegate to spec's own builder
    spec_builder = spec_builders[reader_type]
    try:
        return spec_builder(otherproperties)
    except KeyError as e:
        raise ValueError(
            f"Missing required configuration for '{reader_type}' reader: {e}"
        ) from e
    except Exception as e:
        raise ValueError(f"Failed to create '{reader_type}' spec: {e}") from e
