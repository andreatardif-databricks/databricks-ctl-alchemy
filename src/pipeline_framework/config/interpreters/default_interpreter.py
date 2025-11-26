"""
YAML config builder implementation
"""
from config.base_interpreter import BaseConfigBuilder
from config.pipeline_config import PipelineConfig


class YAMLConfigBuilder(BaseConfigBuilder):
    """YAML-based config builder that creates PipelineConfig from raw config"""
    
    def build_config(self, config: dict, spark=None) -> PipelineConfig:
        """
        Build configuration from YAML structure
        
        Args:
            config: Full configuration dict including pipeline and table config
            spark: SparkSession instance
            
        Returns:
            PipelineConfig object with structured configuration
        """
        pipeline_config = config.get('pipeline', {})
        table_config = pipeline_config.get('table', {})
        
        catalog = pipeline_config.get('catalog', '')
        schema = pipeline_config.get('schema', '')
        
        return PipelineConfig.from_dict(table_config, catalog=catalog, schema=schema, spark=spark)
