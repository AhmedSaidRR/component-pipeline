"""Source 1: read electronic components from a JSON REST API with requests."""
from __future__ import annotations

import time
from typing import Any, Callable, Optional

import requests

from ..base import BaseSource

#: Every component record must carry these keys.
REQUIRED_FIELDS = ("part_number", "manufacturer", "category", "lifecycle", "price_usd")


def validate_record(record: Any) -> bool:
    """A record is good only if it is a dict that has all the required fields."""
    return isinstance(record, dict) and all(field in record for field in REQUIRED_FIELDS)


class ApiSource(BaseSource):
    name = "api_source"

    def __init__(
        self,
        url: str,
        timeout: float = 10.0,
        retries: int = 3,
        session: Optional[requests.Session] = None,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        super().__init__()
        self.url = url
        self.timeout = float(timeout)
        self.retries = max(1, int(retries))
        # session and sleep are injected so tests can run offline and fast.
        self.session = session or requests.Session()
        self.sleep = sleep
        self.records_read = 0

    def _get_json(self) -> Any:
        """GET the URL with a timeout and simple retry (wait 1s, then 2s, then 4s)."""
        last_error: Optional[Exception] = None
        for attempt in range(1, self.retries + 1):
            try:
                response = self.session.get(self.url, timeout=self.timeout)
                response.raise_for_status()
                return response.json()
            except (requests.RequestException, ValueError) as exc:
                last_error = exc
                self.log.warning("attempt %d/%d failed: %s", attempt, self.retries, exc)
                if attempt < self.retries:
                    self.sleep(2 ** (attempt - 1))
        reason = "%s: %s" % (type(last_error).__name__, str(last_error)[:120])
        raise RuntimeError(
            "could not read %s after %d tries (%s). Is the mock API running? "
            "Open a second window and run: python scripts\\mock_api.py"
            % (self.url, self.retries, reason)
        )

    def run(self, data: None = None) -> list:
        payload = self._get_json()
        items = payload.get("items") if isinstance(payload, dict) else payload
        if not isinstance(items, list):
            raise ValueError("unexpected API shape: expected a list or {'items': [...]}")
        good = [dict(record, _source="api") for record in items if validate_record(record)]
        skipped = len(items) - len(good)
        if skipped:
            self.log.warning("skipped %d records missing required fields", skipped)
        self.records_read = len(good)
        self.log.info("fetched %d valid records", len(good))
        return good

    def summary(self):
        return "fetched %d records from %s" % (self.records_read, self.url)
