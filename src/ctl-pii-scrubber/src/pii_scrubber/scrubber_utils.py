from abc import ABC, abstractmethod
import copy
import re
from enum import Enum
from typing import Callable
import phonenumbers
from phonenumbers import phonenumberutil, geocoder
import logging

logger = logging.getLogger(__name__)

class ScrubberUtils(ABC):
    
    @classmethod
    def custom_scrubbing(cls, *, privateai_reponse: dict, entity_to_scrub: str, scrubbing_func: Callable[[str], str]):
        """
        Custom scrubbing for a specific entity type. Function is applied to the text of the entity.
        """
        result = copy.deepcopy(privateai_reponse)
        for entity in result.get("entities", []):
            if entity.get("best_label", "") == entity_to_scrub:
                text_to_replace = entity['processed_text']
                try:
                    text_to_replace_with = scrubbing_func(entity["text"])
                    if text_to_replace_with is not None:
                        result["processed_text"] = result["processed_text"].replace(f"[{text_to_replace}]", text_to_replace_with)
                    else:
                        logger.warning(f"Skipping replacement for entity {entity_to_scrub} because the text is not valid for replacement")
                except ValueError as e:
                    logger.error(f"Failed to scrub entity {entity_to_scrub}: {e}")
        return result
    
    @classmethod
    def revert_scrubbing(cls, *, privateai_reponse: dict, entity_to_revert: str):
        """
        Revert scrubbing for a specific entity type.
        """
        def revert_scrubbing_func(x): return x
        
        return cls.custom_scrubbing(privateai_reponse=privateai_reponse, entity_to_scrub=entity_to_revert, scrubbing_func=revert_scrubbing_func)

