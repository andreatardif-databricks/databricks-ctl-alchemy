"""
JSON source specification
"""
from dataclasses import dataclass, field
from typing import Dict, Any


@dataclass
class JSONSpec:
    """JSON source specification for cloudFiles Auto Loader"""
    options: Dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_config(cls, otherproperties: dict) -> 'JSONSpec':
        """
        Build JSONSpec from otherproperties dict

        Args:
            otherproperties: The 'otherproperties' section from YAML

        Returns:
            JSONSpec with options extracted

        Examples:
            >>> props = {'json': {'options': {'multiLine': True}}}
            >>> spec = JSONSpec.from_config(props)
            >>> spec.options
            {'multiLine': True}
        """
        json_config = otherproperties.get('json', {})
        options = json_config.get('options', {})

        return cls(options=options)