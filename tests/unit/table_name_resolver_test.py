"""
Unit tests for TableNameResolver
"""

import sys
from pathlib import Path
from unittest.mock import Mock

import pytest

# Add src directory to path for imports
sys.path.insert(0, str(Path(__file__).parent.parent.parent / "src"))

# Mock Databricks-specific imports before importing
sys.modules["pyspark.pipelines"] = Mock()
sys.modules["databricks.sdk.core"] = Mock()

from pipeline_framework.config.table_name_resolver import TableNameResolver


class TestTableNameResolver:
    """Test TableNameResolver class"""

    def test_extract_firstname_simple_email(self):
        """Test firstname extraction from simple email"""
        resolver = TableNameResolver()
        assert resolver.extract_firstname("john@example.com") == "john"

    def test_extract_firstname_with_dots(self):
        """Test firstname extraction from email with dots"""
        resolver = TableNameResolver()
        assert resolver.extract_firstname("john.doe@example.com") == "john"

    def test_extract_firstname_no_email_domain(self):
        """Test firstname extraction from identifier without @ symbol"""
        resolver = TableNameResolver()
        assert resolver.extract_firstname("john.doe") == "john"
        assert resolver.extract_firstname("john_doe") == "john"

    def test_extract_firstname_single_name(self):
        """Test firstname extraction from single name"""
        resolver = TableNameResolver()
        assert resolver.extract_firstname("john") == "john"

    def test_extract_firstname_empty_raises(self):
        """Test that empty identifier raises ValueError"""
        resolver = TableNameResolver()
        with pytest.raises(ValueError, match="Identifier cannot be empty"):
            resolver.extract_firstname("")

    def test_apply_user_prefix_with_name(self):
        """Test applying user prefix with username"""
        resolver = TableNameResolver()
        # apply_user_prefix now concatenates the provided prefix directly
        result = resolver.apply_user_prefix("callers", "john_")
        assert result == "john_callers"

    def test_apply_user_prefix_none(self):
        """Test that None prefix returns original table name"""
        resolver = TableNameResolver()
        result = resolver.apply_user_prefix("callers", None)
        assert result == "callers"

    def test_apply_user_prefix_empty_string(self):
        """Test that empty string prefix returns original table name"""
        resolver = TableNameResolver()
        result = resolver.apply_user_prefix("callers", "")
        assert result == "callers"

    def test_extract_firstname_email_with_hyphen_in_local_part(self):
        """Hyphen is not a separator; 'john-doe' is a single segment before @."""
        resolver = TableNameResolver()
        assert resolver.extract_firstname("john-doe@example.com") == "john-doe"

    def test_extract_firstname_email_with_numbers(self):
        """Digits in the local part are preserved in the firstname."""
        resolver = TableNameResolver()
        assert resolver.extract_firstname("john123@example.com") == "john123"

    def test_apply_user_prefix_preserves_table_name(self):
        """Test that table name is preserved in output"""
        resolver = TableNameResolver()
        tables = ["callers", "counselors", "follow_ups"]
        for table in tables:
            result = resolver.apply_user_prefix(table, "test_")
            assert result.endswith(f"_{table}")
            assert result.startswith("test_")
