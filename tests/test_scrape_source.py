"""Tests for the HTML scraping source. A fake session keeps them offline."""
import pytest

from pipeline.base import StageError
from pipeline.sources.scrape_source import ScrapeSource

PAGE = """
<html><body>
<table id="components">
  <tr><th>Part No.</th><th>Mfr</th><th>Type</th><th>Status</th><th>Price (USD)</th></tr>
  <tr><td>pn-1000</td><td> TI </td><td>op-amp</td><td>Active</td><td>$1.20</td></tr>
  <tr><td>SR-5001</td><td>NXP</td><td>MOSFET</td><td>EOL</td><td>Call for price</td></tr>
  <tr><td>broken row with one cell</td></tr>
</table>
</body></html>
"""


class FakeResponse:
    def __init__(self, text):
        self.text = text

    def raise_for_status(self):
        return None


class FakeSession:
    def __init__(self, text):
        self.text = text
        self.calls = 0

    def get(self, url, timeout):
        self.calls += 1
        return FakeResponse(self.text)


def test_parse_returns_rows_keyed_by_the_page_headers():
    rows = ScrapeSource("http://test", session=FakeSession(PAGE)).run()
    assert len(rows) == 2                      # the broken row is skipped
    assert rows[0]["Part No."] == "pn-1000"
    assert rows[0]["Mfr"] == "TI"              # padding collapsed
    assert rows[0]["Price (USD)"] == "$1.20"
    assert rows[0]["_source"] == "scrape"


def test_missing_table_is_reported():
    source = ScrapeSource("http://test", session=FakeSession("<html><body>no table</body></html>"))
    with pytest.raises(StageError, match="table"):
        source.execute(None)


def test_table_without_headers_is_reported():
    html = "<table id='components'><tr><td>1</td><td>2</td></tr></table>"
    source = ScrapeSource("http://test", session=FakeSession(html))
    with pytest.raises(StageError, match="header"):
        source.execute(None)


def test_it_falls_back_to_the_first_table_on_the_page():
    html = PAGE.replace('id="components"', "")
    rows = ScrapeSource("http://test", session=FakeSession(html)).run()
    assert len(rows) == 2


def test_summary_reports_rows_read():
    source = ScrapeSource("http://test", session=FakeSession(PAGE))
    source.execute(None)
    assert "2 rows" in source.summary()
