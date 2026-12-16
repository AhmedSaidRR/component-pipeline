"""Stage: write records to a JSON Lines file (one JSON object per line)."""
from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

from .base import BaseStage


class JsonlWriter(BaseStage):
    """Take a list of dicts and save it as one .jsonl file. Returns the path."""

    name = "jsonl_writer"

    def __init__(self, directory: str, prefix: str = "records") -> None:
        super().__init__()
        self.directory = Path(directory)
        self.prefix = prefix

    def run(self, records: list) -> Path:
        if not isinstance(records, list):
            raise ValueError("JsonlWriter expects a list of records, got %r" % type(records).__name__)
        self.directory.mkdir(parents=True, exist_ok=True)
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        path = self.directory / ("%s_%s.jsonl" % (self.prefix, stamp))
        with path.open("w", encoding="utf-8") as handle:
            for record in records:
                handle.write(json.dumps(record, ensure_ascii=False) + "\n")
        self.log.info("wrote %d records to %s", len(records), path)
        return path
