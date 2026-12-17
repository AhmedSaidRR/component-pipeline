"""Tests for the PySpark cleaning stage.

Most of these run without Spark: the Java check and the row mapping are plain
Python. The last test starts a real Spark session and is skipped when Java 17+
or pyspark is missing, so the suite still passes on a machine without them.
"""
import json
import sys

import pytest

from pipeline.base import StageError
from pipeline.spark_clean import (
    CANONICAL_STRUCT,
    SparkCleanStage,
    _java_major,
    _java_major_version,
    _normalize_payload,
)

#: Read once at import time: the Spark test is skipped on a machine without Java 17+.
HAS_JAVA_17 = (_java_major_version() or 0) >= 17

API_ROW = {
    "part_number": "PN-1000",
    "manufacturer": "TI",
    "category": "Op-Amp",
    "lifecycle": "Active",
    "price_usd": 1.5,
    "_source": "api",
}

SCRAPE_ROW = {
    "Part No.": "sr-5001",
    "Mfr": " STMicro ",
    "Type": "op-amp",
    "Status": "EOL",
    "Price (USD)": "Call for price",
    "_source": "scrape",
}


def test_java_major_reads_every_version_shape():
    assert _java_major('openjdk version "17.0.21.1" 2026-11-17') == 17
    assert _java_major('openjdk version "21" 2023-09-19') == 21
    assert _java_major('java version "11.0.30" 2026-01-20') == 11
    assert _java_major('java version "1.8.0_402"') == 8
    assert _java_major("no version here") is None
    assert _java_major("") is None


def test_stage_stops_when_java_is_old(monkeypatch):
    monkeypatch.setattr("pipeline.spark_clean._java_major_version", lambda: 11)
    with pytest.raises(StageError, match="Java 17 or 21"):
        SparkCleanStage().execute([API_ROW])


def test_stage_stops_when_java_is_missing(monkeypatch):
    monkeypatch.setattr("pipeline.spark_clean._java_major_version", lambda: None)
    with pytest.raises(StageError, match="Temurin"):
        SparkCleanStage().execute([API_ROW])


def test_stage_explains_how_to_install_pyspark(monkeypatch):
    monkeypatch.setitem(sys.modules, "pyspark", None)
    with pytest.raises(StageError, match="pip install"):
        SparkCleanStage().execute([API_ROW])


def test_payload_mapping_handles_both_sources():
    api = _normalize_payload(json.dumps(API_ROW))
    assert api["part_number"] == "PN-1000"
    assert api["source"] == "api"

    scrape = _normalize_payload(json.dumps(SCRAPE_ROW))
    assert scrape["part_number"] == "SR-5001"
    assert scrape["manufacturer"] == "STMicro"
    assert scrape["lifecycle"] == "Obsolete"
    assert scrape["price_usd"] is None
    assert scrape["source"] == "scrape"


def test_payload_mapping_drops_nulls_before_mapping():
    # This is the shape Spark hands over after reading a mixed JSONL file: every
    # column exists, and the ones that do not belong to this row are null.
    payload = {"part_number": None, "manufacturer": None, "Part No.": "sr-5001",
               "Mfr": "NXP", "Type": "MOSFET", "Status": "Active",
               "Price (USD)": "$2.00", "_source": "scrape"}
    record = _normalize_payload(json.dumps(payload))
    assert record["part_number"] == "SR-5001"
    assert record["manufacturer"] == "NXP"


def test_payload_mapping_rejects_rows_it_cannot_use():
    assert _normalize_payload(json.dumps({"Mfr": "no part number", "_source": "scrape"})) is None
    assert _normalize_payload(json.dumps({"part_number": "A1"})) is None       # no source
    assert _normalize_payload("not json") is None
    assert _normalize_payload(json.dumps([1, 2, 3])) is None


def test_the_shipped_config_builds_the_spark_stage():
    from pipeline.config import build_stages, load_pipeline_config

    env = {
        "API_URL": "http://test/components",
        "SCRAPE_URL": "http://test/components.html",
        "API_TIMEOUT_SECONDS": "5",
        "API_RETRIES": "2",
        "RAW_DIR": "data/raw",
        "PROCESSED_DIR": "data/processed",
        "ORACLE_USER": "pipeline",
        "ORACLE_PASSWORD": "Supplier#2026",
        "ORACLE_DSN": "127.0.0.1:1521/FREEPDB1",
    }
    stages = build_stages(load_pipeline_config(env=env)["stages"])
    assert [stage.name for stage in stages] == ["jsonl_writer", "spark_clean", "jsonl_writer"]
    spark_stage = stages[1]
    assert isinstance(spark_stage, SparkCleanStage)
    assert spark_stage.report_path.name == "quality_report_spark.json"
    assert spark_stage.master == "local[2]"


def test_the_struct_type_covers_every_canonical_field():
    from pipeline.schema import CANONICAL_FIELDS

    for field in CANONICAL_FIELDS:
        assert field + ":" in CANONICAL_STRUCT


@pytest.mark.skipif(not HAS_JAVA_17, reason="needs Java 17 or newer for a real Spark session")
def test_spark_output_matches_the_pandas_output(tmp_path):
    """The whole point of this stage: same input, same output as the Pandas path."""
    pytest.importorskip("pyspark")
    from pipeline.clean import CleanStage
    from pipeline.normalize import NormalizeStage

    rows = [
        dict(API_ROW),
        dict(API_ROW, part_number="PN-1001", price_usd=10.0, category="Op-Amp"),
        dict(API_ROW, part_number="PN-1002", price_usd=None, category="Op-Amp"),
        dict(API_ROW, part_number="PN-1003", price_usd=4.0, category="MOSFET"),
        dict(SCRAPE_ROW),
        dict(SCRAPE_ROW, **{"Part No.": "PN-1003", "Price (USD)": "$5.00"}),
        dict(SCRAPE_ROW, **{"Part No.": "SR-5002", "Status": "Last Time Buy",
                            "Price (USD)": "$1.00"}),
    ]

    expected = CleanStage().execute(NormalizeStage().execute(rows))
    stage = SparkCleanStage(warehouse_dir=str(tmp_path / "warehouse"))
    actual = stage.execute(rows)

    assert actual == expected
    assert stage.report["rows_out"] == len(expected)
    assert stage.report["duplicates_removed"] == 1
    assert stage.report["price_imputed"] == 2
    assert stage.report["lifecycle_unknown"] == 1
