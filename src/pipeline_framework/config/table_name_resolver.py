"""
Table name resolver module.
Handles table name prefixing for local deployments and firstname extraction.
"""

import logging
import re

logger = logging.getLogger(__name__)


class TableNameResolver:
    """Handles table name prefixing for local deployments"""

    def apply_user_prefix(
        self, table_name: str, user_prefix: str | None
    ) -> str:
        """
        Apply user prefix to table name for local deployments.

        Args:
            table_name: Original table name
            user_prefix: User email or identifier, or None for production

        Returns:
            Prefixed table name (e.g., "john_table") or original name

        Example:
            >>> resolver = TableNameResolver()
            >>> resolver.apply_user_prefix("callers", "john.doe@example.com")
            "john_callers"
            >>> resolver.apply_user_prefix("callers", None)
            "callers"
        """
        if not user_prefix:
            return table_name

        # Extract firstname from email/identifier
        firstname = self.extract_firstname(user_prefix)
        return f"{firstname}_{table_name}"

    def extract_firstname(self, identifier: str) -> str:
        """
        Extract firstname from email address or identifier.

        Handles formats:
        - Simple email: "john@example.com" → "john"
        - Email with dots: "john.doe@example.com" → "john"
        - Email with underscores: "john_doe@example.com" → "john"
        - Non-email identifiers: "john.doe" → "john"

        Args:
            identifier: Email address or identifier string

        Returns:
            Extracted firstname (first part before @ or first separator)

        Raises:
            ValueError: If identifier is empty or invalid
        """
        if not identifier:
            msg = "Identifier cannot be empty"
            raise ValueError(msg)

        # Remove email domain if present (everything after @)
        local_part = identifier.split("@")[0] if "@" in identifier else identifier

        # Split by dots or underscores and take the first part
        # This handles: "john.doe", "john_doe", or just "john"
        parts = re.split(r"[._]", local_part)
        firstname = parts[0] if parts else local_part

        if not firstname:
            msg = f"Could not extract firstname from identifier: {identifier}"
            raise ValueError(msg)

        logger.debug(
            "Extracted firstname '%s' from identifier '%s'", firstname, identifier
        )
        return firstname
