"""Stage: write records to a JSON Lines file (one JSON object per line)."""
from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

from .base import BaseStage


class JsonlWriter(BaseStage):
    """Save a list of dicts as one .jsonl file.

    Returns the path by default. With `passthrough=True` it saves the file and
    returns the records unchanged, so a later stage can keep working on them.
    """

    name = "jsonl_writer"

    def __init__(self, directory: str, prefix: str = "records", passthrough: bool = False) -> None:
        super().__init__()
        self.directory = Path(directory)
        self.prefix = prefix
        self.passthrough = bool(passthrough)
        self.last_path: Optional[Path] = None
        self.last_count = 0

    def run(self, records: list):
        if not isinstance(records, list):
            raise ValueError("JsonlWriter expects a list of records, got %r" % type(records).__name__)
        self.directory.mkdir(parents=True, exist_ok=True)
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        path = self.directory / ("%s_%s.jsonl" % (self.prefix, stamp))
        with path.open("w", encoding="utf-8") as handle:
            for record in records:
                handle.write(json.dumps(record, ensure_ascii=False) + "\n")
        self.last_path = path
        self.last_count = len(records)
        self.log.info("wrote %d records to %s", len(records), path)
        return records if self.passthrough else path

    def summary(self):
        if self.last_path is None:
            return None
        return "%d records -> %s" % (self.last_count, self.last_path)
