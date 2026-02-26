"""
Unit tests for ConfigLoader.
"""

import pytest
import tempfile
import yaml
from hermes.pipeline_framework.config.config_loader import ConfigLoader


class TestConfigLoader:
    """Test suite for ConfigLoader class."""
    
    def test_load_yaml_raises_file_not_found_when_path_missing(self):
        """Type: Negative - Verify FileNotFoundError for missing file."""
        loader = ConfigLoader()
        
        with pytest.raises(FileNotFoundError):
            loader.load_yaml("/tmp/does_not_exist_at_all_xyz.yml")
    
    def test_load_yaml_raises_yaml_error_on_malformed_content(self):
        """Type: Negative - Verify YAMLError for malformed YAML."""
        loader = ConfigLoader()
        content = "key: [unclosed bracket\n  nested: value"
        
        with tempfile.NamedTemporaryFile("w", suffix=".yml", delete=False) as f:
            f.write(content)
            path = f.name
        
        with pytest.raises(yaml.YAMLError):
            loader.load_yaml(path)
    
    def test_apply_environment_substitution_multiple_variables_in_one_string(self):
        """Type: Unit - Verify multiple ${var} substitutions in one string."""
        loader = ConfigLoader()
        content = "catalog: ${catalog}_${env}_bronze"
        subs = {"catalog": "ctl", "env": "prod"}
        
        result = loader.apply_environment_substitution(content, subs)
        
        assert result == "catalog: ctl_prod_bronze"
    
    def test_apply_environment_substitution_variable_appears_multiple_times(self):
        """Type: Unit - Verify same variable substituted multiple times."""
        loader = ConfigLoader()
        content = "a: ${env}, b: ${env}, c: ${env}"
        subs = {"env": "dev"}
        
        result = loader.apply_environment_substitution(content, subs)
        
        assert result == "a: dev, b: dev, c: dev"
    
    def test_apply_environment_substitution_no_matching_variables_returns_unchanged(self):
        """Type: Unit/Edge - Verify unmatched placeholders left as-is."""
        loader = ConfigLoader()
        content = "catalog: ${other_var}"
        subs = {"env": "dev"}
        
        result = loader.apply_environment_substitution(content, subs)
        
        assert result == "catalog: ${other_var}"
    
    def test_load_and_substitute_with_empty_substitutions_dict(self):
        """Type: Edge - Verify empty substitutions dict doesn't cause errors."""
        loader = ConfigLoader()
        
        with tempfile.NamedTemporaryFile("w", suffix=".yml", delete=False) as f:
            f.write("key: value\n")
            path = f.name
        
        result = loader.load_and_substitute(path, {})
        
        assert result == {"key": "value"}
    
    def test_load_and_substitute_variable_in_yaml_not_in_substitutions_left_as_is(self):
        """Type: Edge - Verify unmatched placeholders survive YAML parsing."""
        loader = ConfigLoader()
        
        with tempfile.NamedTemporaryFile("w", suffix=".yml", delete=False) as f:
            f.write("catalog: ${env}_bronze\n")
            path = f.name
        
        result = loader.load_and_substitute(path, {})
        
        assert result["catalog"] == "${env}_bronze"
    
    def test_load_yaml_valid_file_returns_dict(self):
        """Type: Unit - Verify successful YAML loading."""
        loader = ConfigLoader()
        
        with tempfile.NamedTemporaryFile("w", suffix=".yml", delete=False) as f:
            f.write("key: value\nnested:\n  inner: 123\n")
            path = f.name
        
        result = loader.load_yaml(path)
        
        assert result == {"key": "value", "nested": {"inner": 123}}
