"""
JSON source specification
"""
from dataclasses import dataclass, field
from typing import Dict, Any


@dataclass
class JSONSpec:
    """JSON source specification for cloudFiles Auto Loader"""
    options: Dict[str, Any] = field(default_factory=dict)