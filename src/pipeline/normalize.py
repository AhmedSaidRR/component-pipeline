"""Stage: turn raw records from every source into the one canonical schema."""
from __future__ import annotations

from .base import BaseStage
from .schema import SchemaError, normalize_record


class NormalizeStage(BaseStage):
    """Take raw records tagged with `_source` and emit canonical records."""

    name = "normalize"

    def __init__(self) -> None:
        super().__init__()
        self.rows_in = 0
        self.rows_out = 0
        self.skipped = 0

    def run(self, records: list) -> list:
        if not isinstance(records, list):
            raise ValueError("NormalizeStage expects a list of records")
        cleaned = []
        skipped = 0
        for raw in records:
            source = raw.get("_source") if isinstance(raw, dict) else None
            try:
                cleaned.append(normalize_record(raw, source))
            except SchemaError as exc:
                skipped += 1
                self.log.warning("skipped one record: %s", exc)
        self.rows_in = len(records)
        self.rows_out = len(cleaned)
        self.skipped = skipped
        self.log.info("normalized %d of %d records (%d skipped)",
                      self.rows_out, self.rows_in, skipped)
        return cleaned

    def summary(self):
        return "%d raw records -> %d canonical, %d skipped" % (
            self.rows_in, self.rows_out, self.skipped)
