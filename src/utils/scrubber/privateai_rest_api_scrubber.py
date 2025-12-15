import logging
import sys

import requests

from utils.scrubber.privatai_config_utils import PrivateAIConfigUtils
from utils.scrubber.privateai_utils import (
    PrivateAIResponseReplaceStrategyFactory,
    ScrubberUtils,
)
from utils.scrubber.scrubber import ScrubberStrategy

logger = logging.getLogger(__name__)

logging.basicConfig(
    stream=sys.stdout,
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)

ENDPOINT_TIMEOUT = 300


class ScrubberPrivateAIRESTAPI(ScrubberStrategy, ScrubberUtils, PrivateAIConfigUtils):
    def __init__(
        self,
        *,
        url: str,
        config: dict | None = None,
        api_key: str | None = None,
        backoff_factor: int = 1,
        api_url: str = "process/text",
        phone_number_region: str = "US",
        max_retries: int = 3,
    ):
        """
        Initialize the scrubber.
        url: The URL of the Private AI REST API, e.g. https://api.private.ai:443/process/text
        config: A dictionary of configuration options for the scrubber.
        api_key: The API key to use for authentication.
        backoff_factor: The backoff factor to use for REST API requests.
        """
        if config is None:
            config = {}
        self.__endpoint_url = f"{url}/{api_url}"
        self.__backoff_factor = backoff_factor
        self.__headers = (
            {"Content-Type": "application/json", "x-api-key": api_key}
            if api_key
            else {"Content-Type": "application/json"}
        )
        self.__config = config
        self.response_replacer_strategies = (
            PrivateAIResponseReplaceStrategyFactory.get_strategy(
                privateai_config=config, phone_number_region=phone_number_region
            )
        )
        self.__max_retries = max_retries

        logger.info("ScrubberPrivateAIRESTAPI initialized with following parameters:")
        logger.info(f"Endpoint URL: {self.__endpoint_url=}")
        logger.info(f"Payload template: {self.get_payload_template(config)=}")
        logger.info(f"Max retries: {self.__max_retries=}")
        [
            logger.info(
                f"The following replace strategies are enabled: {strategy.__class__.__name__}"
            )
            for strategy in self.response_replacer_strategies
        ]

    def response_parse(self, response: requests.Response) -> str:
        response_json = response.json()[0]

        for replace_strategy in self.response_replacer_strategies:
            response_json = replace_strategy.run(privateai_reponse=response_json)

        return response_json["processed_text"]

    def _make_api_request(
        self, *, payload: dict, current_retry_attempt: int = 0
    ) -> str:
        """
        Make request to Private AI API with retry logic.

        Args:
            payload: Request payload
            current_retry_attempt: Current retry attempt number

        Returns:
            str: Processed text response

        Raises:
            RuntimeError: If all retry attempts fail
        """
        from time import sleep

        try:
            response = requests.post(
                self.__endpoint_url,
                json=payload,
                headers=self.__headers,
                timeout=ENDPOINT_TIMEOUT,
            )
            response.raise_for_status()
            return self.response_parse(response)

        except (
            requests.exceptions.Timeout,
            requests.exceptions.ConnectionError,
            requests.exceptions.HTTPError,
        ) as e:
            if current_retry_attempt >= self.__max_retries:
                if isinstance(e, requests.exceptions.Timeout):
                    logger.error(
                        f"Request timed out while connecting to Private AI API after {self.__max_retries} retries"
                    )
                    raise RuntimeError(
                        "Request timed out while connecting to Private AI API after "
                        f"{self.__max_retries} retries"
                    ) from e
                elif isinstance(e, requests.exceptions.ConnectionError):
                    logger.error(
                        f"Failed to connect to Private AI API endpoint after {self.__max_retries} retries"
                    )
                    raise RuntimeError(
                        "Failed to connect to Private AI API endpoint after "
                        f"{self.__max_retries} retries"
                    ) from e
                else:
                    logger.error(
                        f"HTTP error occurred after {self.__max_retries} retries: {str(e)}"
                    )
                    raise RuntimeError(
                        f"HTTP error occurred after {self.__max_retries} retries: {str(e)}"
                    ) from e

            # Exponential backoff before recursive retry
            logger.warning(
                f"Retrying request to Private AI API after {self.__backoff_factor * (2**current_retry_attempt)} seconds"
            )
            sleep(self.__backoff_factor * (2**current_retry_attempt))
            return self._make_api_request(
                payload=payload, current_retry_attempt=current_retry_attempt + 1
            )

        except Exception as e:
            logger.error(f"Unexpected error calling Private AI API: {str(e)}")
            raise e

    def post(self, *, text: str | list[str]) -> str:
        """
        Process text through Private AI API.

        Args:
            text: Text to process

        Returns:
            str: Processed text with PII removed
        """
        if text is None:
            return ""

        payload = self.get_payload_template(self.__config)

        # If text is a string, convert it to a list
        if isinstance(text, str):
            payload["text"] = [text]
        else:
            payload["text"] = text

        # Log batch size to identify row-based vs batch processing
        logger.info(f"🔍 API call with batch size: {len(payload['text'])} items")

        return self._make_api_request(payload=payload)

    def post_with_entities(
        self,
        *,
        text: str,
        enable_entities: list[str] | None = None,
        disable_entities: list[str] | None = None,
    ) -> str:
        """
        Process text through Private AI API.

        Args:
            text: Text to process
            enable_entities: List of entities to enable, provided entities will have priority over disable_entities & default config (provided in constructor)
            disable_entities: List of entities to disable, provided entities will have priority over default config (provided in constructor)
        Returns:
            str: Processed text with removed entities
        """
        if enable_entities is None:
            enable_entities = []
        if disable_entities is None:
            disable_entities = []
        if text is None:
            return ""

        payload = self.get_payload_template(self.__config)
        if enable_entities or disable_entities:
            payload = self.merge_entity_types_into_config(
                config=payload,
                enable_entities=enable_entities,
                disable_entities=disable_entities,
            )

        payload["text"] = [text]

        return self._make_api_request(payload=payload)


class BatchScrubberPrivateAIRESTAPI(ScrubberPrivateAIRESTAPI):
    def __init__(
        self,
        *,
        url,
        config: dict | None = None,
        api_key=None,
        backoff_factor=2,
        api_url="process/text",
        phone_number_region="US",
        max_retries=3,
    ):
        if config is None:
            config = {}
        super().__init__(
            url=url,
            config=config,
            api_key=api_key,
            backoff_factor=backoff_factor,
            api_url=api_url,
            phone_number_region=phone_number_region,
            max_retries=max_retries,
        )

    def response_parse(self, response):
        response_json = response.json()
        for replace_strategy in self.response_replacer_strategies:
            for i in range(len(response_json)):
                response_json[i] = replace_strategy.run(
                    privateai_reponse=response_json[i]
                )

        return [record["processed_text"] for record in response_json]
