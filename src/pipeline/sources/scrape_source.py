"""Source 2: read components from an HTML table with requests + BeautifulSoup."""
from __future__ import annotations

import time
from typing import Callable, Optional

import requests
from bs4 import BeautifulSoup

from ..base import BaseSource


class ScrapeSource(BaseSource):
    """Fetch an HTML page and turn its component table into raw records.

    The records keep the page's own column names ("Part No.", "Mfr", ...).
    Mapping them to our schema is the normalizer's job, not this stage's.
    """

    name = "scrape_source"

    def __init__(
        self,
        url: str,
        table_id: str = "components",
        timeout: float = 10.0,
        retries: int = 3,
        session: Optional[requests.Session] = None,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        super().__init__()
        self.url = url
        self.table_id = table_id
        self.timeout = float(timeout)
        self.retries = max(1, int(retries))
        self.session = session or requests.Session()
        self.sleep = sleep
        self.rows_read = 0

    def _get_html(self) -> str:
        last_error: Optional[Exception] = None
        for attempt in range(1, self.retries + 1):
            try:
                response = self.session.get(self.url, timeout=self.timeout)
                response.raise_for_status()
                return response.text
            except (requests.RequestException, ValueError) as exc:
                last_error = exc
                self.log.warning("attempt %d/%d failed: %s", attempt, self.retries, exc)
                if attempt < self.retries:
                    self.sleep(2 ** (attempt - 1))
        raise RuntimeError(
            "could not read %s after %d tries (%s: %s). Is the mock API running? "
            "Open a second window and run: python scripts\\mock_api.py"
            % (self.url, self.retries, type(last_error).__name__, str(last_error)[:120])
        )

    def parse(self, html: str) -> list:
        """Turn the HTML table into a list of dicts keyed by the page's headers."""
        soup = BeautifulSoup(html, "html.parser")
        table = soup.find("table", id=self.table_id) or soup.find("table")
        if table is None:
            raise ValueError("no <table> found in %s" % self.url)
        headers = [" ".join(cell.get_text().split()) for cell in table.find_all("th")]
        if not headers:
            raise ValueError("the table in %s has no header row (<th> cells)" % self.url)
        records = []
        for row in table.find_all("tr"):
            cells = row.find_all("td")
            if len(cells) != len(headers):
                continue  # header row, or a broken row: skip it
            record = {headers[i]: " ".join(cells[i].get_text().split())
                      for i in range(len(headers))}
            record["_source"] = "scrape"
            records.append(record)
        self.rows_read = len(records)
        self.log.info("parsed %d rows from %s", len(records), self.url)
        return records

    def run(self, data: None = None) -> list:
        return self.parse(self._get_html())

    def summary(self):
        return "read %d rows from %s" % (self.rows_read, self.url)
