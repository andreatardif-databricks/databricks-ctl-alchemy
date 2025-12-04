# ruff: noqa: S101, E402

from pii_scrubber.scrubber import ScrubberContext, ScrubberStrategy


# Dummy class to test abstract strategy behavior
class DummyStrategy(ScrubberStrategy):
    def post(self, *, text):
        return f"processed:{text}"


def test_scrubber_strategy_basic_post():
    strat = DummyStrategy()
    assert strat.post(text="hello") == "processed:hello"


def test_scrubber_context_calls_strategy():
    strat = DummyStrategy()
    ctx = ScrubberContext(strategy=strat)
    assert ctx.post(text="world") == "processed:world"


def test_scrubber_context_post_with_entities_calls_base_method():
    strat = DummyStrategy()
    ctx = ScrubberContext(strategy=strat)
    # post_with_entities on base calls post()
    assert (
        ctx.post_with_entities(text="abc", enable_entities=["AGE"]) == "processed:abc"
    )


def test_scrubber_strategy_version_and_commit():
    strat = DummyStrategy()
    assert isinstance(strat.get_version(), str)
    assert isinstance(strat.get_git_commit_hash(), str)
