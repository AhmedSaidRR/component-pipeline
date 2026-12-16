"""Tests for the normalize stage."""
from pipeline.base import StageError
from pipeline.normalize import NormalizeStage

RAW = [
    {"part_number": "pn-1000", "manufacturer": "TI", "category": "Op-Amp",
     "lifecycle": "Active", "price_usd": 1.5, "_source": "api"},
    {"Part No.": "sr-5001", "Mfr": "NXP", "Type": "MOSFET",
     "Status": "EOL", "Price (USD)": "$2.00", "_source": "scrape"},
    {"Mfr": "no part number", "_source": "scrape"},
]


def test_it_maps_both_sources_and_counts_skips():
    stage = NormalizeStage()
    records = stage.execute(RAW)
    assert len(records) == 2
    assert {record["source"] for record in records} == {"api", "scrape"}
    assert stage.rows_in == 3
    assert stage.skipped == 1
    assert "2 canonical" in stage.summary()


def test_a_non_list_input_fails_loudly():
    import pytest
    with pytest.raises(StageError):
        NormalizeStage().execute({"not": "a list"})
