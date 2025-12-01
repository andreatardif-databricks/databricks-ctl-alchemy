import pytest
import dataclasses
from pii_scrubber.basic_scrubber import ScrubberBasedOnKeyWords
from pii_scrubber.scrubber import ScrubberContext


@dataclasses.dataclass(frozen=True)
class TestCaseV1:
    text: str
    expected_result: str


@pytest.mark.parametrize(
    "test_case",
    [
        TestCaseV1(
            text="Hi, i Beyonce am @handle and am from Denver",
            expected_result="Hi, i [scrubbed] am [scrubbed] and am from [scrubbed]"
        ),
        TestCaseV1(
            text="Hello from Denver",
            expected_result="Hello from [scrubbed]"
        ),
        TestCaseV1(
            text="Hello from January",
            expected_result="Hello from January"
        ),
        TestCaseV1(
            text="Where are you? In Seattle?",
            expected_result="Where are you? In [scrubbed]?"
        ),
        TestCaseV1(
            text="The best cities: Denver, Austin, LA, SF, and state IL. I was there with my friends: BaMBii Woody "
                 "Beyonce",
            expected_result="The best cities: [scrubbed], [scrubbed], LA, SF, and state IL. I was there with my "
                            "friends: [scrubbed] [scrubbed] [scrubbed]"
        ),
        TestCaseV1(
            text="",
            expected_result=""
        ),
        TestCaseV1(
            text=None,
            expected_result=""
        ),
    ])
def test_message(test_case: TestCaseV1):
    scrubber = ScrubberBasedOnKeyWords()
    scrubber_cnx = ScrubberContext(strategy=scrubber)
    assert scrubber.post(text=test_case.text) == test_case.expected_result
    assert scrubber_cnx.post(text=test_case.text) == test_case.expected_result

