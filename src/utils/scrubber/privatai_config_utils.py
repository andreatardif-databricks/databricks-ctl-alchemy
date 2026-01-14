import logging

logger = logging.getLogger(__name__)


class PrivateAIConfigUtils:
    @classmethod
    def get_payload_template(cls, config: dict | None = None) -> dict:
        """
        Returns a template for the request payload with merged configuration.

        Args:
            config: Additional configuration to merge with default and instance config

        Returns:
            dict: The merged request template
        """
        template = {
            "text": [],
            "link_batch": False,
        }

        # Merge with passed config
        if config:
            template.update(config)

        return template
