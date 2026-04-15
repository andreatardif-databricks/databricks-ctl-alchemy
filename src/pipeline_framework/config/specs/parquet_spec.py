"""
Parquet source specification
"""

from dataclasses import dataclass, field
from typing import Any


@dataclass
class ParquetSpec:
    """Parquet source specification for cloudFiles Auto Loader"""

    options: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_config(cls, otherproperties: dict) -> "ParquetSpec":
        """
        Build ParquetSpec from otherproperties dict

        Args:
            otherproperties: The 'otherproperties' section from YAML

        Returns:
            ParquetSpec with options extracted

        Examples:
            >>> props = {'parquet': {'options': {'cloudFiles.maxFilesPerTrigger': '50'}}}
            >>> spec = ParquetSpec.from_config(props)
            >>> spec.options
            {'cloudFiles.maxFilesPerTrigger': '50'}
        """
        parquet_config = otherproperties.get("parquet", {})
        options = parquet_config.get("options", {})
        return cls(options=options)
