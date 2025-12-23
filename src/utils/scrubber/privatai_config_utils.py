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

    @classmethod
    def is_entity_enabled(cls, config: dict, entity: str) -> bool:
        """
        Check if a specific entity is enabled in entity_types configuration.

        Args:
            config: Configuration dictionary containing entity_detection settings
            entity: The entity to check for

        Returns:
            bool: True if the entity is enabled, False otherwise
        """
        if not config.get("entity_detection"):
            return False

        entity_types = config["entity_detection"].get("entity_types", [])

        for entity_type in entity_types:
            if entity_type.get("type") == "ENABLE" and entity in entity_type.get(
                "value", []
            ):
                return True

        return False
