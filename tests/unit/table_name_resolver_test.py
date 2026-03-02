"""
Unit tests for TableNameResolver.
"""

import pytest
from hermes.pipeline_framework.config.table_name_resolver import TableNameResolver


class TestTableNameResolver:
    """Test suite for TableNameResolver class."""
    
    def test_extract_firstname_email_with_hyphen_in_local_part(self):
        """Type: Edge - Verify hyphen is NOT a separator."""
        resolver = TableNameResolver()
        
        result = resolver.extract_firstname("john-doe@example.com")
        
        assert result == "john-doe"
    
    def test_extract_firstname_email_with_numbers(self):
        """Type: Edge - Verify numbers are preserved."""
        resolver = TableNameResolver()
        
        result = resolver.extract_firstname("john123@example.com")
        
        assert result == "john123"
    
    def test_extract_firstname_non_email_with_dots(self):
        """Type: Unit - Verify dots are separators."""
        resolver = TableNameResolver()
        
        result = resolver.extract_firstname("john.doe")
        
        assert result == "john"
    
    def test_extract_firstname_non_email_with_underscores(self):
        """Type: Unit - Verify underscores are separators."""
        resolver = TableNameResolver()
        
        result = resolver.extract_firstname("john_doe")
        
        assert result == "john"
    
    def test_extract_firstname_single_word_identifier(self):
        """Type: Unit - Verify single word returned as-is."""
        resolver = TableNameResolver()
        
        result = resolver.extract_firstname("john")
        
        assert result == "john"
    
    def test_extract_firstname_empty_string_raises_value_error(self):
        """Type: Negative - Verify empty string raises ValueError."""
        resolver = TableNameResolver()
        
        with pytest.raises(ValueError, match="cannot be empty"):
            resolver.extract_firstname("")
    
    def test_extract_firstname_standard_email(self):
        """Type: Unit - Verify standard email parsing."""
        resolver = TableNameResolver()
        
        result = resolver.extract_firstname("john.doe@example.com")
        
        assert result == "john"
    
    def test_apply_user_prefix_none_returns_table_name_unchanged(self):
        """Type: Unit - Verify None prefix returns unchanged table name."""
        resolver = TableNameResolver()
        
        result = resolver.apply_user_prefix("callers", None)
        
        assert result == "callers"
    
    def test_apply_user_prefix_empty_string_returns_table_name_unchanged(self):
        """Type: Edge - Verify empty string prefix returns unchanged table name."""
        resolver = TableNameResolver()
        
        result = resolver.apply_user_prefix("callers", "")
        
        assert result == "callers"
    
    def test_apply_user_prefix_applies_prefix(self):
        """Type: Unit - Verify user prefix is applied correctly."""
        resolver = TableNameResolver()
        
        result = resolver.apply_user_prefix("callers", "john@example.com")
        
        assert result == "john_callers"
    
    def test_apply_user_prefix_extracts_firstname_from_complex_email(self):
        """Type: Unit - Verify firstname extraction in prefix application."""
        resolver = TableNameResolver()
        
        result = resolver.apply_user_prefix("callers", "jane.doe@company.com")
        
        assert result == "jane_callers"
