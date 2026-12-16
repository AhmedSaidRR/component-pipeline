"""Tests for the JSONL writer."""
import json

from pipeline.storage import JsonlWriter

RECORDS = [
    {"part_number": "A1", "manufacturer": "TI"},
    {"part_number": "A2", "manufacturer": "NXP"},
]


def test_writer_creates_directory_and_file(tmp_path):
    target = tmp_path / "raw"
    path = JsonlWriter(str(target), prefix="test").execute(RECORDS)
    assert path.parent == target
    assert path.name.startswith("test_") and path.suffix == ".jsonl"
    lines = path.read_text(encoding="utf-8").splitlines()
    assert len(lines) == 2
    assert json.loads(lines[0]) == RECORDS[0]


def test_writer_rejects_a_non_list(tmp_path):
    from pipeline.base import StageError
    import pytest

    with pytest.raises(StageError):
        JsonlWriter(str(tmp_path)).execute({"not": "a list"})
