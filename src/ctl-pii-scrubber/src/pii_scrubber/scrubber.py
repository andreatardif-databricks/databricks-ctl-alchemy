from abc import ABC, abstractmethod
from typing import Union, List
import logging
import sys
from pii_scrubber._version import __version__, __git_commit_hash__
logger = logging.getLogger(__name__)

logging.basicConfig(stream=sys.stdout, level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')

class ScrubberStrategy(ABC):
    
    def __init__(self):
        version = self.get_version() if hasattr(self, 'get_version') else __version__
        commit = self.get_git_commit_hash() if hasattr(self, 'get_git_commit_hash') else __git_commit_hash__
        logger.info(f"Initialized {self.__class__.__name__} with version: {version}, commit: {commit}")
    
    @abstractmethod
    def post(self, *, text: Union[str, List[str]]) -> Union[str, List[str]]:
        raise NotImplementedError("This method isn't implemented")
    
    def post_with_entities(self, *, text: str, enable_entities: list[str] = [], disable_entities: list[str] = []) -> str:
        logger.warning("ScrubberPrivateAI.post_with_entities is not implemented, returning default post")
        return self.post(text=text)
    
    def get_version(self) -> str:
        return __version__
    
    def get_git_commit_hash(self) -> str:
        return __git_commit_hash__


class ScrubberContext:
    def __init__(self, *, strategy: ScrubberStrategy):
        self.__scrubber = strategy

    def post(self, *, text: Union[str, List[str]]) -> Union[str, List[str]]:
        return self.__scrubber.post(text=text)
    
    def post_with_entities(self, *, text: str, enable_entities: list[str] = [], disable_entities: list[str] = []) -> str:
        """
        This method is used to manage which entities should be enabled and/or disabled by post
        """
        return self.__scrubber.post_with_entities(text=text, enable_entities=enable_entities, disable_entities=disable_entities)
    
    def get_version(self) -> str:
        return self.__scrubber.get_version()
    
    def get_git_commit_hash(self) -> str:
        return self.__scrubber.get_git_commit_hash()
