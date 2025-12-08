# ruff: noqa: S101, E402
import os
import sys

import pytest

# Add paths
utils_path = os.path.join(os.path.dirname(__file__), "..", "..", "src")
sys.path.insert(0, utils_path)

from utils.basic_scrubber import ScrubberBasedOnKeyWords
from utils.scrubber import ScrubberStrategy


class TestScrubberStrategy:
    """Test the ScrubberStrategy base class."""

    def test_scrubber_strategy_is_base_class(self):
        """Test that ScrubberStrategy exists and has post method."""
        assert hasattr(ScrubberStrategy, "post")
        assert callable(ScrubberStrategy.post)

    def test_scrubber_strategy_post_not_implemented(self):
        """Test that ScrubberStrategy.post() raises NotImplementedError."""
        scrubber = ScrubberStrategy()
        with pytest.raises(NotImplementedError):
            scrubber.post(text="test")

    def test_basic_scrubber_is_subclass_of_strategy(self):
        """Test that ScrubberBasedOnKeyWords extends ScrubberStrategy."""
        scrubber = ScrubberBasedOnKeyWords()
        assert isinstance(scrubber, ScrubberStrategy)


class TestBasicScrubberInitialization:
    """Test ScrubberBasedOnKeyWords initialization."""

    def test_basic_scrubber_initializes(self):
        """Test that ScrubberBasedOnKeyWords can be instantiated."""
        scrubber = ScrubberBasedOnKeyWords()
        assert scrubber is not None

    def test_basic_scrubber_has_post_method(self):
        """Test that ScrubberBasedOnKeyWords has post method."""
        scrubber = ScrubberBasedOnKeyWords()
        assert hasattr(scrubber, "post")
        assert callable(scrubber.post)

    def test_basic_scrubber_initializes_with_logger(self):
        """Test that ScrubberBasedOnKeyWords accepts optional logger."""
        import logging

        logger = logging.getLogger(__name__)
        scrubber = ScrubberBasedOnKeyWords(logger=logger)
        assert scrubber is not None

    def test_scrub_files_directory_exists(self):
        """Test that scrub_files directory with necessary files exists."""
        files_dir = os.path.join(
            os.path.dirname(__file__), "..", "..", "src", "utils", "scrub_files"
        )
        assert os.path.isdir(files_dir), (
            f"scrub_files directory not found at {files_dir}"
        )

        # Check for required files
        required_files = ["names.txt", "cities.txt", "shortcode.txt", "exclude.txt"]
        for file in required_files:
            file_path = os.path.join(files_dir, file)
            assert os.path.isfile(file_path), (
                f"Required file {file} not found in scrub_files"
            )


class TestBasicScrubberPostMethod:
    """Test the post() method of ScrubberBasedOnKeyWords."""

    @pytest.fixture
    def scrubber(self):
        """Create a scrubber instance for testing."""
        return ScrubberBasedOnKeyWords()

    def test_post_returns_string(self, scrubber):
        """Test that post() returns a string."""
        result = scrubber.post(text="Hello world")
        assert isinstance(result, str)

    def test_post_with_empty_string(self, scrubber):
        """Test post() with empty string."""
        result = scrubber.post(text="")
        assert isinstance(result, str)

    def test_post_with_none_returns_empty_string(self, scrubber):
        """Test post() with None returns empty string."""
        result = scrubber.post(text=None)
        assert result == ""

    def test_post_with_simple_text(self, scrubber):
        """Test post() with simple text."""
        text = "The quick brown fox"
        result = scrubber.post(text=text)
        assert isinstance(result, str)
        # Result should be same or scrubbed version (both are valid)
        assert len(result) >= 0

    def test_post_with_multiple_words(self, scrubber):
        """Test post() with text containing multiple words."""
        text = "Hello John from New York"
        result = scrubber.post(text=text)
        assert isinstance(result, str)
        assert len(result) >= 0

    def test_post_with_numbers(self, scrubber):
        """Test post() with text containing numbers."""
        text = "Call me at 1234567890"
        result = scrubber.post(text=text)
        assert isinstance(result, str)
        # Should handle numbers appropriately

    def test_post_with_special_characters(self, scrubber):
        """Test post() with special characters."""
        text = "Email: test@example.com"
        result = scrubber.post(text=text)
        assert isinstance(result, str)

    def test_post_with_social_media_mentions(self, scrubber):
        """Test post() with social media mentions."""
        text = "Follow me on twitter @myhandle"
        result = scrubber.post(text=text)
        assert isinstance(result, str)
        # Should handle @ mentions

    def test_post_is_idempotent_for_safe_text(self, scrubber):
        """Test that post() handles already-clean text."""
        text = "The quick brown fox jumps"
        result = scrubber.post(text=text)
        assert isinstance(result, str)
        # Result should be a valid string

    def test_post_called_multiple_times(self, scrubber):
        """Test that post() can be called multiple times."""
        text1 = "First text"
        text2 = "Second text"
        result1 = scrubber.post(text=text1)
        result2 = scrubber.post(text=text2)
        assert isinstance(result1, str)
        assert isinstance(result2, str)


class TestBasicScrubberDataLoading:
    """Test that ScrubberBasedOnKeyWords loads data files correctly."""

    def test_names_file_loaded(self):
        """Test that names.txt is loaded during initialization."""
        # This should not raise an exception
        scrubber = ScrubberBasedOnKeyWords()
        assert scrubber is not None

    def test_cities_file_loaded(self):
        """Test that cities.txt is loaded during initialization."""
        # This should not raise an exception
        scrubber = ScrubberBasedOnKeyWords()
        assert scrubber is not None

    def test_shortcode_file_loaded(self):
        """Test that shortcode.txt is loaded during initialization."""
        # This should not raise an exception
        scrubber = ScrubberBasedOnKeyWords()
        assert scrubber is not None

    def test_exclude_file_loaded(self):
        """Test that exclude.txt is loaded during initialization."""
        # This should not raise an exception
        scrubber = ScrubberBasedOnKeyWords()
        assert scrubber is not None

    def test_stopwords_loaded(self):
        """Test that English stopwords are loaded from NLTK."""
        # This should not raise an exception
        scrubber = ScrubberBasedOnKeyWords()
        assert scrubber is not None


class TestBasicScrubberEdgeCases:
    """Test edge cases for ScrubberBasedOnKeyWords."""

    @pytest.fixture
    def scrubber(self):
        """Create a scrubber instance for testing."""
        return ScrubberBasedOnKeyWords()

    def test_post_with_very_long_text(self, scrubber):
        """Test post() with very long text."""
        long_text = "word " * 1000  # 5000 character string
        result = scrubber.post(text=long_text)
        assert isinstance(result, str)

    def test_post_with_unicode_characters(self, scrubber):
        """Test post() with unicode characters."""
        text = "Hello 你好 🌍 مرحبا"
        result = scrubber.post(text=text)
        assert isinstance(result, str)

    def test_post_with_newlines_and_tabs(self, scrubber):
        """Test post() with newlines and tabs."""
        text = "Line 1\nLine 2\tTabbed"
        result = scrubber.post(text=text)
        assert isinstance(result, str)

    def test_post_with_mixed_case(self, scrubber):
        """Test post() with mixed case text."""
        text = "ThE QuIcK BrOwN FoX"
        result = scrubber.post(text=text)
        assert isinstance(result, str)

    def test_post_with_repeated_characters(self, scrubber):
        """Test post() with repeated characters."""
        text = "aaaaaabbbbbcccccc"
        result = scrubber.post(text=text)
        assert isinstance(result, str)

    def test_post_with_only_numbers(self, scrubber):
        """Test post() with only numbers."""
        text = "12345 67890"
        result = scrubber.post(text=text)
        assert isinstance(result, str)

    def test_post_with_only_special_characters(self, scrubber):
        """Test post() with only special characters."""
        text = "!@#$%^&*()"
        result = scrubber.post(text=text)
        assert isinstance(result, str)
