from typing import Optional

from privateai_client import PAIClient
from privateai_client import request_objects

from pii_scrubber.scrubber import ScrubberStrategy
from logging import Logger
import logging
import sys

logger = logging.getLogger(__name__)
logging.basicConfig(stream=sys.stdout, level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')

class ScrubberPrivateAI(ScrubberStrategy):
    def __init__(self, url: str, api_key: Optional[str], config: Optional[dict]):
        super().__init__()
        if api_key is None:
            client = PAIClient(url=url)
        else:
            client = PAIClient(url=url, api_key=api_key)
        self.__client = client

    def post(self, *, text: str) -> str:
        if text is None:
            return ""
        else:
            text_request = request_objects.process_text_obj(text=[text])
            response = self.__client.process_text(text_request)
            return response.processed_text[0]

    def extended_post(self, *, text: str) -> str:
        if text is None:
            return ""
        else:
            text_request = request_objects.process_text_obj(text=[text])
            response = self.__client.process_text(text_request)
            return response.json()
