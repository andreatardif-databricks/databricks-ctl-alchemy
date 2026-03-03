"""
Spec module for reader specifications.
"""

from .spec_factory import create_spec
from .specs import JSONSpec, KafkaSpec

__all__ = ["JSONSpec", "KafkaSpec", "create_spec"]
