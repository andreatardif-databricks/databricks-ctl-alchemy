"""
Configuration loader module.
Handles loading and parsing of YAML configurations with environment variable substitution.
"""

import logging
from typing import Any

import yaml

logger = logging.getLogger(__name__)


class ConfigLoader:
    """Handles loading and initial parsing of YAML configurations"""

    def load_yaml(self, config_path: str) -> dict[str, Any]:
        """
        Load YAML configuration file.

        Args:
            config_path: Path to YAML file

        Returns:
            Parsed YAML as dictionary

        Raises:
            FileNotFoundError: If config file doesn't exist
            yaml.YAMLError: If YAML parsing fails
        """
        logger.info("Loading configuration from %s", config_path)
        with open(config_path) as f:
            content = f.read()
        return yaml.safe_load(content)

    def apply_environment_substitution(
        self, content: str, substitutions: dict[str, str]
    ) -> str:
        """
        Replace environment variables in configuration string.

        Args:
            content: YAML content as string
            substitutions: Dict mapping variable names to values
                          e.g., {"env": "dev", "region": "us-east-1"}

        Returns:
            Content with variables substituted

        Example:
            >>> loader = ConfigLoader()
            >>> loader.apply_environment_substitution(
            ...     "catalog: ctl_${env}_bronze",
            ...     {"env": "prod"}
            ... )
            "catalog: ctl_prod_bronze"
        """
        result = content
        for var_name, var_value in substitutions.items():
            placeholder = f"${{{var_name}}}"
            result = result.replace(placeholder, var_value)
        return result

    def load_and_substitute(
        self, config_path: str, substitutions: dict[str, str]
    ) -> dict[str, Any]:
        """
        Load YAML file and apply environment variable substitution.

        This is a convenience method that combines load_yaml and
        apply_environment_substitution.

        Args:
            config_path: Path to YAML file
            substitutions: Dict mapping variable names to values

        Returns:
            Parsed and substituted configuration dictionary
        """
        with open(config_path) as f:
            content = f.read()

        # Apply substitutions
        substituted_content = self.apply_environment_substitution(
            content, substitutions
        )

        # Parse YAML
        return yaml.safe_load(substituted_content)
