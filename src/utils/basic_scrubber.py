import logging
import os
import re
import sys
from logging import Logger

import scrubadub as sc  # for numbers, and emails
from nltk.corpus import stopwords
from pathlib2 import Path
from textblob import TextBlob as tb

from utils.scrubber import ScrubberStrategy

logger = logging.getLogger(__name__)
logging.basicConfig(
    stream=sys.stdout,
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)


class ScrubberBasedOnKeyWords(ScrubberStrategy):
    logger = logging.getLogger(__name__)

    def __init__(self, logger: Logger | None = logger):
        # v2 changes
        # any number with greater than 4 digits should be scrubbed; changed zipcode to scrubbed
        # scrub mentions of social media profiles
        # improved scrubbing of locations
        super().__init__()
        self.__logger = logger
        self.__SOCIAL_MEDIA = ["kik", "instagram", "twitter", "facebook", "@"]
        self.__NOUN_LIST = ["NN", "NNS", "NNP", "NNPS"]

        scrubber = sc.Scrubber()
        try:
            scrubber.remove_detector("ssn")
        except KeyError:
            logger.warning("SSN detector not found to remove")
        except Exception:
            logger.warning("Error removing SSN detector")

        try:
            scrubber.remove_detector("skype")
        except KeyError:
            logger.warning("Skype detector not found to remove")
        except Exception:
            logger.warning("Error removing Skype detector")

        scrubber.remove_detector("credential")

        try:
            scrubber.remove_detector("name")
        except KeyError:
            logger.warning("name detector not found to remove")
        except Exception:
            logger.warning("Error removing name detector")

        self.__scrubber = scrubber

        # load names, cities, and NLTK stop words.
        files_dir = os.path.join(os.path.dirname(__file__), "scrub_files")

        self.__stopwords = set(stopwords.words("english"))

        country = os.getenv("APP_COUNTRY", "")
        city_path = Path(files_dir + "/" + country + "/cities.txt")
        if not city_path.is_file():
            city_path = Path(files_dir + "/cities.txt")
        with city_path.open() as cf:
            city_names = set(cf.read().splitlines())
        first_names = set(
            open(files_dir + "/names.txt", encoding="utf-8").read().splitlines()
        )
        self.__city_short_code = set(
            open(files_dir + "/shortcode.txt", encoding="utf-8").read().splitlines()
        )
        remove_names = set(
            open(files_dir + "/exclude.txt", encoding="utf-8").read().splitlines()
        )

        # create sets data structure for o(1) search
        first_names = set([word.strip().title() for word in first_names])
        self.__scrub_set = (first_names | city_names) - remove_names

    def post(self, *, text: str) -> str:
        if text is None:
            return ""
        else:
            return self.__post(text)

    def __social_media(self, text, word, word_list):
        """
        Function: social media
        Purpose: The function is designed to handle mentions of social media profile.
        Through internal review of corpus containing the mentions, two generic cases stands out:
        1) Profile mentions starting with @ character. Eg: @ankit
        2) Profile mentions separated by a distance of 2 or 3 words from the mention of
           combination of pronoun and social media platform
        Eg: my kik is ankit OR follow me at @ankit
        :param text:
        :param word:
        :param word_list:
        :return: tuple containing string and list of strings
        """

        # get index of the word
        index = word_list.index(word)

        # case 0: @
        if word[0] == "@":
            text = text.replace(word_list[index], "[scrubbed]")
            word_list[index] = "[scrubbed]"

        # case 1: [me/my] social_media is/are/here handle
        if (
            index - 4 >= 0
            and word_list[index - 2].lower() in self.__SOCIAL_MEDIA
            and word_list[index - 1] != "[scrubbed]"
            and (
                word_list[index - 3].lower() in ["me", "my"]
                or word_list[index - 4].lower() in ["me", "my"]
            )
        ):
            text = text.replace(word, "[scrubbed]")
            word_list[index] = "[scrubbed]"

        return text, word_list

    def __post(self, text):
        """
        :param text:
        :type text: string
        :return: Text string with offending items removed
        :rtype: string
        """
        try:
            text = self.__scrubber.clean(text)
        except UnicodeEncodeError:
            return "-- UNREADABLE MESSAGE --"
        except UnicodeDecodeError:
            return "-- UNREADABLE MESSAGE --"
        except sc.exceptions.FilthMergeError:
            return "-- SCRUBBING ERROR --"

        # create word list of the text
        word_list = list(filter(None, re.split(r'[, .!?~*()-:;\r\n"]', text)))

        # iterate through the word_list
        for word in word_list:
            # handle social media
            # print "checking social media"
            text, word_list = self.__social_media(text, word, word_list)

            # handle names and locations
            if (
                word.title() in self.__scrub_set
                and word.lower() not in self.__stopwords
            ):
                text = text.replace(word, "[scrubbed]")
                try:
                    word_list[word_list.index(word)] = "[scrubbed]"
                except ValueError:
                    continue

            # scrub any number with greater than 4 digits
            if word.isdigit() and len(word) >= 4:
                text = text.replace(word, "[scrubbed]")
                try:
                    word_list[word_list.index(word)] = "[scrubbed]"
                except ValueError:
                    continue

            # if city short code exits, then check the windows of the 3 words contain location.
            # If yes, then assumes the words to be location details and scrub.

            if word.upper() in self.__city_short_code:
                try:
                    word_index = word_list.index(word)
                    if (
                        word_index - 3 >= 0
                        and "[scrubbed]" in word_list[word_index - 2 : word_index]
                    ):
                        for word in word_list[word_index - 2 : word_index]:
                            if len(word) > 2 and word != "[scrubbed]":
                                if tb(word).tags in self.__NOUN_LIST:
                                    text = text.replace(word, "[scrubbed]")
                                    word_list[word_list.index(word)] = "[scrubbed]"
                except ValueError:
                    continue

        return text
