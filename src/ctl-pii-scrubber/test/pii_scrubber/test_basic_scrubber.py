# ruff: noqa: S101, E402

import nltk

nltk.download("stopwords")

from pii_scrubber.basic_scrubber import ScrubberBasedOnKeyWords


def test_basic_scrubber_real_execution():
    scrubber = ScrubberBasedOnKeyWords()
    result = scrubber.post(
        text="My name is Akhand and I live in Hyderabad. My email is aps@b.com"
    )

    assert isinstance(result, str)
    assert result != ""
    assert "{{EMAIL}}" in result  # Expecting some scrubbing to have occurred
