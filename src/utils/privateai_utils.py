"""
Utilities for Private AI scrubber including response replacement strategies.
"""

import logging

logger = logging.getLogger(__name__)


class ScrubberUtils:
    """
    Base utility class for scrubber operations.
    Provides common utility methods that can be inherited by scrubber classes.
    """

    pass


class PrivateAIResponseReplaceStrategy:
    """
    Base class for Private AI response replacement strategies.
    """

    def run(self, *, privateai_reponse: dict) -> dict:
        """
        Process and replace content in Private AI response.

        Args:
            privateai_reponse: Response dictionary from Private AI API

        Returns:
            Modified response dictionary
        """
        raise NotImplementedError("Subclasses must implement run()")


class PhoneNumberReplaceStrategy(PrivateAIResponseReplaceStrategy):
    """
    Strategy to replace phone numbers in Private AI responses.
    """

    def __init__(self, phone_number_region: str = "US"):
        self.phone_number_region = phone_number_region

    def run(self, *, privateai_reponse: dict) -> dict:
        """
        Replace phone numbers in the response with a standardized format.

        Args:
            privateai_reponse: Response from Private AI API

        Returns:
            Modified response with phone numbers replaced
        """
        if "entities" not in privateai_reponse:
            return privateai_reponse

        processed_text = privateai_reponse.get("processed_text", "")

        for entity in privateai_reponse.get("entities", []):
            if entity.get("best_label") == "PHONE_NUMBER":
                # Replace phone number with generic placeholder
                original = entity.get("text", "")
                if original in processed_text:
                    processed_text = processed_text.replace(original, "[PHONE_NUMBER]")

        privateai_reponse["processed_text"] = processed_text
        return privateai_reponse


class AgeReplaceStrategy(PrivateAIResponseReplaceStrategy):
    """
    Strategy to replace age values in Private AI responses.
    """

    def run(self, *, privateai_reponse: dict) -> dict:
        """
        Replace age values in the response with a standardized format.

        Args:
            privateai_reponse: Response from Private AI API

        Returns:
            Modified response with ages replaced
        """
        if "entities" not in privateai_reponse:
            return privateai_reponse

        processed_text = privateai_reponse.get("processed_text", "")

        for entity in privateai_reponse.get("entities", []):
            if entity.get("best_label") == "AGE":
                # Replace age with generic placeholder
                original = entity.get("text", "")
                if original in processed_text:
                    processed_text = processed_text.replace(original, "[AGE]")

        privateai_reponse["processed_text"] = processed_text
        return privateai_reponse


class NoOpReplaceStrategy(PrivateAIResponseReplaceStrategy):
    """
    No-operation strategy that returns response unchanged.
    """

    def run(self, *, privateai_reponse: dict) -> dict:
        """Return response unchanged."""
        return privateai_reponse


class PrivateAIResponseReplaceStrategyFactory:
    """
    Factory for creating Private AI response replacement strategies.
    """

    @classmethod
    def get_strategy(
        cls, *, privateai_config: dict = None, phone_number_region: str = "US"
    ) -> list[PrivateAIResponseReplaceStrategy]:
        """
        Get list of replacement strategies based on configuration.

        Args:
            privateai_config: Private AI configuration dictionary
            phone_number_region: Region code for phone number formatting

        Returns:
            List of replacement strategy instances
        """
        strategies = []

        if not privateai_config:
            return [NoOpReplaceStrategy()]

        # Check if phone number entity is enabled
        if cls._is_entity_enabled(privateai_config, "PHONE_NUMBER"):
            strategies.append(PhoneNumberReplaceStrategy(phone_number_region))

        # Check if age entity is enabled
        if cls._is_entity_enabled(privateai_config, "AGE"):
            strategies.append(AgeReplaceStrategy())

        # If no strategies were added, use no-op
        if not strategies:
            strategies.append(NoOpReplaceStrategy())

        return strategies

    @staticmethod
    def _is_entity_enabled(config: dict, entity: str) -> bool:
        """
        Check if a specific entity is enabled in the configuration.

        Args:
            config: Configuration dictionary
            entity: Entity type to check

        Returns:
            True if entity is enabled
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
