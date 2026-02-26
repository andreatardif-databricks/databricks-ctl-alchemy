"""
TableNameResolver - Extracts user prefixes from identifiers and resolves table names.
"""

import re
from typing import Optional


class TableNameResolver:
    """Resolves table names with optional user prefixes."""
    
    def extract_firstname(self, identifier: str) -> str:
        """
        Extract first name from an email or dotted/underscored identifier.
        
        Uses re.split(r"[._]", ...) to split on dots and underscores.
        For emails, splits on @ first, then on dots/underscores in local part.
        
        Args:
            identifier: Email address or identifier string
            
        Returns:
            First name extracted from identifier
            
        Raises:
            ValueError: If identifier is empty
        """
        if not identifier:
            raise ValueError("Identifier cannot be empty")
        
        # Split on @ for emails
        if "@" in identifier:
            local_part = identifier.split("@")[0]
        else:
            local_part = identifier
        
        # Split on dots and underscores
        parts = re.split(r"[._]", local_part)
        
        # Return first part
        return parts[0] if parts else local_part
    
    def apply_user_prefix(self, table_name: str, user_prefix: Optional[str]) -> str:
        """
        Apply user prefix to table name if prefix is provided.
        
        Args:
            table_name: Base table name
            user_prefix: Optional user prefix (can be None or empty string)
            
        Returns:
            Prefixed table name, or original table name if no prefix
        """
        if not user_prefix:
            return table_name
        
        # Extract first name from user prefix
        first_name = self.extract_firstname(user_prefix)
        
        return f"{first_name}_{table_name}"
