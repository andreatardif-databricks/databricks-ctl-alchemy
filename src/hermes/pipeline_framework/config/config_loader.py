"""
ConfigLoader - Loads and processes YAML configuration files with environment substitution.
"""

import re
from typing import Dict, Any
import yaml


class ConfigLoader:
    """Loads YAML configuration files and applies environment variable substitution."""
    
    def load_yaml(self, file_path: str) -> Dict[str, Any]:
        """
        Load a YAML file and return its contents as a dictionary.
        
        Args:
            file_path: Path to the YAML file
            
        Returns:
            Dictionary containing the parsed YAML content
            
        Raises:
            FileNotFoundError: If the file does not exist
            yaml.YAMLError: If the YAML content is malformed
        """
        with open(file_path, 'r') as f:
            return yaml.safe_load(f)
    
    def apply_environment_substitution(self, content: str, substitutions: Dict[str, str]) -> str:
        """
        Replace ${variable} placeholders in content with values from substitutions dict.
        
        Args:
            content: String content containing ${variable} placeholders
            substitutions: Dictionary mapping variable names to replacement values
            
        Returns:
            String with all matched placeholders replaced
        """
        result = content
        for key, value in substitutions.items():
            pattern = f"${{{key}}}"
            result = result.replace(pattern, value)
        return result
    
    def load_and_substitute(self, file_path: str, substitutions: Dict[str, str]) -> Dict[str, Any]:
        """
        Load a YAML file and apply environment variable substitution.
        
        Args:
            file_path: Path to the YAML file
            substitutions: Dictionary of environment variable substitutions
            
        Returns:
            Dictionary containing the parsed YAML with substitutions applied
        """
        with open(file_path, 'r') as f:
            content = f.read()
        
        substituted_content = self.apply_environment_substitution(content, substitutions)
        return yaml.safe_load(substituted_content)
