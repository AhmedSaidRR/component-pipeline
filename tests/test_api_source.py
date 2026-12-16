"""Tests for the API source. A fake session keeps them offline."""
import pytest
import requests

from pipeline.base import StageError
from pipeline.sources.api_source import ApiSource, validate_record

GOOD = {
    "part_number": "A1",
    "manufacturer": "TI",
    "category": "Op-Amp",
    "lifecycle": "Active",
    "price_usd": 1.5,
}
TAGGED = dict(GOOD, _source="api")


class FakeResponse:
    def __init__(self, payload):
        self.payload = payload

    def raise_for_status(self):
        return None

    def json(self):
        return self.payload


class FakeSession:
    """Returns a fixed payload and counts the calls."""

    def __init__(self, payload):
        self.payload = payload
        self.calls = 0

    def get(self, url, timeout):
        self.calls += 1
        return FakeResponse(self.payload)


class FlakySession:
    """Fails the first `failures` calls, then works."""

    def __init__(self, payload, failures):
        self.payload = payload
        self.failures = failures
        self.calls = 0

    def get(self, url, timeout):
        self.calls += 1
        if self.calls <= self.failures:
            raise requests.ConnectionError("connection refused")
        return FakeResponse(self.payload)


def test_validate_record():
    assert validate_record(GOOD)
    assert not validate_record({"part_number": "A1"})
    assert not validate_record("not a dict")


def test_source_keeps_only_valid_records_and_tags_the_source():
    session = FakeSession({"items": [GOOD, {"bad": 1}, "nope"]})
    source = ApiSource("http://test", session=session)
    assert source.execute(None) == [TAGGED]
    assert session.calls == 1


def test_source_accepts_a_plain_list():
    source = ApiSource("http://test", session=FakeSession([GOOD]))
    assert source.run() == [TAGGED]


def test_source_rejects_a_bad_shape():
    source = ApiSource("http://test", session=FakeSession({"items": "oops"}))
    with pytest.raises(StageError):
        source.execute(None)


def test_source_retries_then_succeeds():
    waited = []
    session = FlakySession({"items": [GOOD]}, failures=2)
    source = ApiSource("http://test", retries=3, session=session, sleep=waited.append)
    assert source.execute(None) == [TAGGED]
    assert session.calls == 3
    assert waited == [1, 2]  # 1s then 2s of backoff


def test_source_gives_up_after_all_retries():
    session = FlakySession({"items": [GOOD]}, failures=99)
    source = ApiSource("http://test", retries=2, session=session, sleep=lambda _: None)
    with pytest.raises(StageError, match="mock_api"):
        source.execute(None)
    assert session.calls == 2


def test_summary_counts_what_was_read():
    source = ApiSource("http://test", session=FakeSession({"items": [GOOD, GOOD]}))
    source.execute(None)
    assert "2 records" in source.summary()
