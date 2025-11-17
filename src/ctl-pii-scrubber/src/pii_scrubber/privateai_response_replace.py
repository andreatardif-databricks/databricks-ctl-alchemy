import re
import sys
import copy
import yaml
import logging
from importlib import resources
from abc import ABC, abstractmethod
from typing import Optional, List, Dict

import phonenumbers
from phonenumbers import geocoder

from pii_scrubber.privatai_config_utils import PrivateAIConfigUtils

logger = logging.getLogger(__name__)
logging.basicConfig(stream=sys.stdout, level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')

class PrivateAIResponseReplaceStrategy(ABC):
    """
    Strategy for replacing entities (text) in the PrivateAI response.
    """
        
    @property
    @abstractmethod
    def entities_to_scrub(self) -> list[str]:
        raise NotImplementedError(f"{self.__class__.__name__}.entities_to_scrub() property isn't implemented")
    
    def run(self, privateai_reponse: dict) -> dict:
        return self._custom_scrubbing(privateai_reponse=privateai_reponse)
    
    @abstractmethod
    def _custom_scrubbing_text(self, *, text: str) -> Optional[str]:
        """
        return the value to replace with or None if the text is not valid
        """
        raise NotImplementedError(f"{self.__class__.__name__}._custom_scrubbing_text() method isn't implemented")

    def _custom_scrubbing(self, *, privateai_reponse: dict) -> dict:
        """
        Custom scrubbing for a specific entity type. Function is applied to the text of the entity.
        """
        result = copy.deepcopy(privateai_reponse)
        for entity in result.get("entities", []):
            entity_best_label = entity.get("best_label", "")
            if entity_best_label in self.entities_to_scrub:
                text_to_replace = entity['processed_text']
                try:
                    text_to_replace_with = self._custom_scrubbing_text(text=entity["text"])
                    if text_to_replace_with is not None:
                        result["processed_text"] = result["processed_text"].replace(f"[{text_to_replace}]", text_to_replace_with)
                    else:
                        logger.warning(f"Skipping replacement for entity {entity_best_label} because the text is not valid for replacement")
                except ValueError as e:
                    logger.error(f"Failed to scrub entity {entity_best_label}: {e}")
        return result
    

class PrivateAIResponsePhoneNumberReplaceStrategy(PrivateAIResponseReplaceStrategy):
    
    
    @property
    def entities_to_scrub(self) -> list[str]:
        return ["PHONE_NUMBER"]

    def __init__(self, *, phone_number_region: str = "US"):
        logger.info(f"{self.__class__.__name__} has been initialised")
        self.__phone_number_region = phone_number_region      
    
    def _custom_scrubbing_text(self, *, text: str) -> Optional[str]:
        try:
            if not self.checking_valid_phone_numbers(text=text):
                return None
            phone_number_parsed = phonenumbers.parse(text, self.__phone_number_region)
            parsed_text = geocoder.description_for_number(phone_number_parsed, 'en')
            if parsed_text:
                return f"[{parsed_text}]"
            else:
                # incomplete digits will return as null
                return None
        except phonenumbers.phonenumberutil.NumberParseException as e:
            logger.error(f"Exception: Failed to parse phone number with region {self.__phone_number_region}, error: {e}")
            raise ValueError(f"Exception: Failed to parse phone number with region {self.__phone_number_region}, error: {e}, text: {text}")
    
    def checking_valid_phone_numbers(cls, *, text: str) -> bool:
        """
        Check if the text contains a valid phone number.
        """
        text_clean = re.sub(r"\s+", "", text)
        pattern = r"^(?![A-Za-z])\+?\d{7,12}$"

        return bool(re.match(pattern, text_clean))
    
class PrivateAIResponseAgeBucketingReplaceStrategy(PrivateAIResponseReplaceStrategy):
    
    @property
    def entities_to_scrub(self) -> List[str]:
        return ["AGE"]    
    
    def __init__(self):
        logger.info(f"{self.__class__.__name__} has been initialised")
        self.__age_buckets_mapping = self.read_age_buckets_mapping(file_path="age_buckets.yaml")
        logger.info(f"Numbers of Age buckets keys: {len(self.__age_buckets_mapping)}")

    def _get_age_bucket(self, *, text: str) -> str:
        if text.lower() not in self.__age_buckets_mapping:
            logger.warning(f"Age bucket for text '{text}' not found in mapping, returning BUCKETING_ERROR")
        return f"[AGE: {self.__age_buckets_mapping.get(text.lower(), 'BUCKETING_ERROR')}]"

    def _custom_scrubbing_text(self, *, text: str) -> Optional[str]:
        return self._get_age_bucket(text=text)
    
    def read_age_buckets_mapping(self, *, file_path: str, encoding='utf-8') -> Dict[str, str]:

        with resources.files('pii_scrubber').joinpath(file_path).open('r', encoding=encoding) as file:
            list_of_dicts = yaml.safe_load(file)
            result_dict = {}
            duplicate_keys = []
            
            for d in list_of_dicts:
                for key, value in d.items():
                    if key in result_dict:
                        duplicate_keys.append(key)
                    result_dict[key] = value

        if duplicate_keys:
            raise ValueError(f"Duplicate keys detected: {duplicate_keys}")
        return result_dict

class PrivateAIResponseReplaceStrategyFactory(PrivateAIConfigUtils):
    
    @classmethod
    def get_strategy(cls, *, privateai_config: dict, **kwargs) -> List[PrivateAIResponseReplaceStrategy]:
        strategies = []
        if cls.has_phone_number_enabled(privateai_config):
            phone_number_region = kwargs.get("phone_number_region", "US")
            strategies.append(PrivateAIResponsePhoneNumberReplaceStrategy(phone_number_region=phone_number_region))
        
        if cls.has_age_enabled(privateai_config):
            strategies.append(PrivateAIResponseAgeBucketingReplaceStrategy())
        
        return strategies
    