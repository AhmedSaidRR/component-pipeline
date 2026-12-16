"""Tests for the Pandas cleaning stage and its three quality checks."""
import json

from pipeline.clean import CleanStage

RECORDS = [
    # duplicate part number: the second row has the price, so it should win
    {"part_number": "A1", "manufacturer": "TI", "category": "Op-Amp",
     "lifecycle": "Active", "price_usd": None, "source": "scrape"},
    {"part_number": "A1", "manufacturer": "TI", "category": "Op-Amp",
     "lifecycle": "Active", "price_usd": 10.0, "source": "api"},
    # no price at all: should be filled with the Op-Amp median (10.0)
    {"part_number": "A2", "manufacturer": "NXP", "category": "Op-Amp",
     "lifecycle": "NRND", "price_usd": None, "source": "api"},
    # lifecycle the warehouse does not allow
    {"part_number": "A3", "manufacturer": "NXP", "category": "MOSFET",
     "lifecycle": "Last Time Buy", "price_usd": 4.0, "source": "scrape"},
]


def test_duplicates_are_removed_and_the_priced_row_wins():
    rows = CleanStage().execute(RECORDS)
    a1 = [row for row in rows if row["part_number"] == "A1"]
    assert len(a1) == 1
    assert a1[0]["price_usd"] == 10.0
    assert a1[0]["source"] == "api"


def test_missing_price_is_filled_from_the_category_median():
    stage = CleanStage()
    rows = stage.execute(RECORDS)
    a2 = [row for row in rows if row["part_number"] == "A2"][0]
    assert a2["price_usd"] == 10.0
    assert stage.report["price_imputed"] == 1


def test_report_counts_every_check():
    stage = CleanStage()
    stage.execute(RECORDS)
    report = stage.report
    assert report["rows_in"] == 4
    assert report["duplicates_removed"] == 1
    assert report["price_imputed"] == 1
    assert report["lifecycle_unknown"] == 1
    assert report["rows_out"] == 3
    assert report["by_source"] == {"api": 2, "scrape": 1}


def test_report_is_written_to_disk_when_a_path_is_given(tmp_path):
    path = tmp_path / "out" / "quality_report.json"
    CleanStage(report_path=str(path)).execute(RECORDS)
    saved = json.loads(path.read_text(encoding="utf-8"))
    assert saved["rows_out"] == 3


def test_empty_input_is_handled():
    stage = CleanStage()
    assert stage.execute([]) == []
    assert stage.report["rows_out"] == 0


def test_unknown_lifecycle_becomes_unknown():
    rows = CleanStage().execute(RECORDS)
    a3 = [row for row in rows if row["part_number"] == "A3"][0]
    assert a3["lifecycle"] == "Unknown"


def test_rows_come_out_sorted_by_category_then_part_number():
    rows = CleanStage().execute(RECORDS)
    keys = [(row["category"], row["part_number"]) for row in rows]
    assert keys == sorted(keys)
    assert all(isinstance(row["price_usd"], float) for row in rows)
