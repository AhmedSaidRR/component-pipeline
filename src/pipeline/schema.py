"""One schema for every source.

Each source brings its own column names and its own messy values. This module
turns both of them into the same six fields, so every stage after it stops
caring where a record came from. The JSON API, the HTML page and the Oracle
supplier table all end up in the same six columns.
"""
from __future__ import annotations

import re
from decimal import ROUND_HALF_EVEN, Decimal
from typing import Any, Optional

#: The canonical shape of one component record.
CANONICAL_FIELDS = (
    "part_number",
    "manufacturer",
    "category",
    "lifecycle",
    "price_usd",
    "source",
)

#: Where each source keeps each canonical field.
FIELD_MAPS = {
    "api": {
        "part_number": "part_number",
        "manufacturer": "manufacturer",
        "category": "category",
        "lifecycle": "lifecycle",
        "price_usd": "price_usd",
    },
    "scrape": {
        "part_number": "Part No.",
        "manufacturer": "Mfr",
        "category": "Type",
        "lifecycle": "Status",
        "price_usd": "Price (USD)",
    },
    # Oracle hands back the column names in upper case, exactly as the table has them.
    "oracle": {
        "part_number": "PART_NUMBER",
        "manufacturer": "MANUFACTURER",
        "category": "CATEGORY",
        "lifecycle": "LIFECYCLE",
        "price_usd": "UNIT_PRICE",
    },
}

#: The lifecycle values the warehouse is allowed to contain.
KNOWN_LIFECYCLES = ("Active", "NRND", "Obsolete", "Unknown")

LIFECYCLE_MAP = {
    "active": "Active",
    "in production": "Active",
    "nrnd": "NRND",
    "not recommended for new designs": "NRND",
    "obsolete": "Obsolete",
    "eol": "Obsolete",
    "end of life": "Obsolete",
    "discontinued": "Obsolete",
}

MANUFACTURER_ALIASES = {
    "ti": "TI",
    "texas instruments": "TI",
    "st": "STMicro",
    "stmicroelectronics": "STMicro",
    "analog devices inc.": "Analog Devices",
    "analog devices": "Analog Devices",
}

CATEGORY_MAP = {
    "op-amp": "Op-Amp",
    "op amp": "Op-Amp",
    "opamp": "Op-Amp",
    "mosfet": "MOSFET",
    "microcontroller": "Microcontroller",
    "capacitor": "Capacitor",
    "resistor": "Resistor",
    "voltage regulator": "Voltage Regulator",
}

_NUMBER = re.compile(r"[^0-9.,-]")


_CENTS = Decimal("0.01")


def round_price(value: Any) -> Optional[float]:
    """Round a price to 2 decimals with the same rule pandas uses (half to even).

    Rounding looks trivial until two engines disagree: 11.745 is stored as
    11.745000000000001, Python's round() turns that into 11.75, and pandas turns it
    into 11.74. Cleaning the float noise first and then rounding half to even keeps
    the Pandas stage and the Spark stage on the same cent.
    """
    if value is None:
        return None
    number = float(value)
    if number != number:  # NaN
        return None
    cleaned = round(number, 10)
    return float(Decimal(repr(cleaned)).quantize(_CENTS, rounding=ROUND_HALF_EVEN))


class SchemaError(Exception):
    """A record cannot be turned into the canonical shape."""


def clean_text(value: Any) -> str:
    """Collapse spaces and drop the padding that HTML and CSV love to add."""
    if value is None:
        return ""
    return " ".join(str(value).split())


def parse_price(value: Any) -> Optional[float]:
    """'$1.20' -> 1.2, 'USD 3.50' -> 3.5, 'Call for price' -> None, -5 -> None."""
    if value is None:
        return None
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value) if value > 0 else None
    text = clean_text(value).replace(",", "")
    digits = _NUMBER.sub("", text)
    if not digits or digits in {"-", ".", "-."}:
        return None
    try:
        number = float(digits)
    except ValueError:
        return None
    return number if number > 0 else None


def normalize_lifecycle(value: Any) -> str:
    """Map the synonyms we know; leave anything else for the cleaning stage to judge."""
    text = clean_text(value)
    if not text:
        return "Unknown"
    return LIFECYCLE_MAP.get(text.lower(), text)


def normalize_manufacturer(value: Any) -> str:
    text = clean_text(value)
    if not text:
        return "Unknown"
    return MANUFACTURER_ALIASES.get(text.lower(), text)


def normalize_category(value: Any) -> str:
    text = clean_text(value)
    if not text:
        return "Unknown"
    return CATEGORY_MAP.get(text.lower(), text.title())


def normalize_record(raw: dict, source: str) -> dict:
    """Map one raw record from `source` into the canonical shape."""
    if source not in FIELD_MAPS:
        raise SchemaError("no field map for source %r (known: %s)"
                          % (source, ", ".join(sorted(FIELD_MAPS))))
    mapping = FIELD_MAPS[source]
    part_number = clean_text(raw.get(mapping["part_number"])).upper()
    if not part_number:
        raise SchemaError("record from %s has no part number: %r" % (source, raw))
    return {
        "part_number": part_number,
        "manufacturer": normalize_manufacturer(raw.get(mapping["manufacturer"])),
        "category": normalize_category(raw.get(mapping["category"])),
        "lifecycle": normalize_lifecycle(raw.get(mapping["lifecycle"])),
        "price_usd": parse_price(raw.get(mapping["price_usd"])),
        "source": source,
    }
