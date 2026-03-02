"""
Spec module for reader specifications.
"""

from .specs import JSONSpec, KafkaSpec
from .spec_factory import create_spec

__all__ = ["JSONSpec", "KafkaSpec", "create_spec"]
