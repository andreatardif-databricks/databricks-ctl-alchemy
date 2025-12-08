import copy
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

    @classmethod
    def has_phone_number_enabled(cls, config: dict) -> bool:
        """
        Check if PHONE_NUMBER is enabled in entity_types configuration.
        """
        return cls.is_entity_enabled(config, "PHONE_NUMBER")

    @classmethod
    def has_age_enabled(cls, config: dict) -> bool:
        """
        Check if AGE is enabled in entity_types configuration.
        """
        return cls.is_entity_enabled(config, "AGE")

    @classmethod
    def merge_entity_types_into_config(
        cls,
        *,
        config: dict,
        enable_entities: list[str] | None = None,
        disable_entities: list[str] | None = None,
    ) -> dict:
        """
        Args:
            config: Current payload-template config
            enable_entities: List of entities to enable, provided entities will have priority over disable_entities & default config (provided in constructor)
            disable_entities: List of entities to disable, provided entities will have priority over default config (provided in constructor)
        """
        if enable_entities is None:
            enable_entities = []
        if disable_entities is None:
            disable_entities = []
        if enable_entities or disable_entities:
            config_template = copy.deepcopy(config)
            if not config_template.get("entity_detection"):
                config_template["entity_detection"] = cls.get_empty_entity_types()

            fixed_entities_to_enable = set(enable_entities)
            fixed_entities_to_disable = set(disable_entities).difference(
                fixed_entities_to_enable
            )

            whole_enabled_entities = set()
            whole_disabled_entities = set()
            # we need to merge enabled & disabled entities with already existing in config and prioritize enable_entities over disable_entities
            for entity_type in config_template["entity_detection"]["entity_types"]:
                if entity_type["type"] == "ENABLE":
                    whole_enabled_entities = (
                        set(entity_type["value"])
                        .union(fixed_entities_to_enable)
                        .difference(fixed_entities_to_disable)
                    )
                    entity_type["value"] = list(whole_enabled_entities)

            for entity_type in config_template["entity_detection"]["entity_types"]:
                if entity_type["type"] == "DISABLE":
                    whole_disabled_entities = (
                        set(entity_type["value"])
                        .union(fixed_entities_to_disable)
                        .difference(whole_enabled_entities)
                    )
                    entity_type["value"] = list(whole_disabled_entities)

        else:
            config_template = config

        return config_template

    @classmethod
    def get_empty_entity_types(cls) -> dict:
        """
        Returns an empty entity_types dictionary.
        """
        entity_types = {
            "entity_types": [
                {
                    "type": "DISABLE",
                    "value": [],
                },
                {
                    "type": "ENABLE",
                    "value": [],
                },
            ],
            "return_entity": True,
        }
        return entity_types
