"""Tests for the one-schema mapping. No network, no files."""
import pytest

from pipeline.schema import (
    CANONICAL_FIELDS,
    SchemaError,
    normalize_lifecycle,
    normalize_record,
    parse_price,
    round_price,
)


@pytest.mark.parametrize("raw,expected", [
    ("$1.20", 1.2),
    ("12.40", 12.4),
    ("USD 3.50", 3.5),
    ("  $ 7 ", 7.0),
    ("1,234.50", 1234.5),
    (2.5, 2.5),
    ("Call for price", None),
    ("", None),
    ("   ", None),
    ("N/A", None),
    (None, None),
    ("-4", None),
    (0, None),
])
def test_parse_price(raw, expected):
    assert parse_price(raw) == expected


@pytest.mark.parametrize("raw,expected", [
    ("Active", "Active"),
    ("active", "Active"),
    ("NRND", "NRND"),
    ("Not Recommended for New Designs", "NRND"),
    ("EOL", "Obsolete"),
    ("Discontinued", "Obsolete"),
    ("", "Unknown"),
    ("Unknown", "Unknown"),
    ("Last Time Buy", "Last Time Buy"),   # unknown to the map: cleaning decides
])
def test_normalize_lifecycle(raw, expected):
    assert normalize_lifecycle(raw) == expected


def test_api_record_maps_to_the_canonical_shape():
    record = normalize_record(
        {"part_number": "pn-1000", "manufacturer": "Texas Instruments", "category": "op-amp",
         "lifecycle": "active", "price_usd": 1.5, "_source": "api"},
        "api",
    )
    assert tuple(record) == CANONICAL_FIELDS
    assert record["part_number"] == "PN-1000"
    assert record["manufacturer"] == "TI"
    assert record["category"] == "Op-Amp"
    assert record["lifecycle"] == "Active"
    assert record["price_usd"] == 1.5
    assert record["source"] == "api"


def test_scrape_record_uses_the_page_column_names():
    record = normalize_record(
        {"Part No.": "sr-5001", "Mfr": " STMicro ", "Type": "MOSFET",
         "Status": "EOL", "Price (USD)": "Call for price"},
        "scrape",
    )
    assert record["part_number"] == "SR-5001"
    assert record["manufacturer"] == "STMicro"
    assert record["category"] == "MOSFET"
    assert record["lifecycle"] == "Obsolete"
    assert record["price_usd"] is None


def test_record_without_a_part_number_is_rejected():
    with pytest.raises(SchemaError):
        normalize_record({"manufacturer": "TI"}, "api")


def test_unknown_source_is_rejected():
    with pytest.raises(SchemaError, match="field map"):
        normalize_record({"part_number": "A1"}, "carrier-pigeon")


@pytest.mark.parametrize("raw,expected", [
    (11.745000000000001, 11.74),   # the float noise pandas also ignores
    (11.745, 11.74),
    (12.345, 12.34),               # Python's round() would say 12.35
    (0.125, 0.12),
    (18.25, 18.25),
    (None, None),
])
def test_round_price_matches_the_pandas_rule(raw, expected):
    assert round_price(raw) == expected
