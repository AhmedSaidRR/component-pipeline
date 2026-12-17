"""Tests for the Oracle source and for the three-source pipeline.

Every test here runs offline. The database is replaced by a fake that replays
tests/fixtures/supplier_parts.json, which holds exactly the rows the container's
seed script inserts, so the logic is covered without Docker.
"""
import json
import socket
import sys
from datetime import datetime
from decimal import Decimal
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

from fake_oracle import FakeConnection, load_fixture, recorded_connection  # noqa: E402
from mock_api import build_page_rows, build_records  # noqa: E402

from pipeline.base import StageError  # noqa: E402
from pipeline.clean import CleanStage  # noqa: E402
from pipeline.normalize import NormalizeStage  # noqa: E402
from pipeline.sources.oracle_source import (OracleSource, _json_safe,  # noqa: E402
                                            dsn_parts, oracle_reachable)

ROWS_IN_TABLE = 120

#: What the three sources produce together: 200 API + 80 HTML + 120 Oracle rows.
EXPECTED_REPORT = {
    "rows_in": 400,
    "duplicates_removed": 65,
    "price_imputed": 30,
    "lifecycle_unknown": 22,
    "rows_out": 335,
    "by_source": {"api": 199, "oracle": 76, "scrape": 60},
}


def raw_from_all_three_sources():
    api = [dict(record, _source="api") for record in build_records()]
    scrape = [dict(row, _source="scrape") for row in build_page_rows()]
    oracle = OracleSource(connect=recorded_connection()).execute(None)
    return api + scrape + oracle


# -- reading the table -------------------------------------------------------

def test_it_reads_every_recorded_row():
    source = OracleSource(connect=recorded_connection())
    records = source.execute(None)

    assert len(records) == ROWS_IN_TABLE
    assert source.rows_read == ROWS_IN_TABLE
    assert {record["_source"] for record in records} == {"oracle"}
    assert source.summary() == ("read 120 supplier rows from SUPPLIER_PARTS at "
                                "127.0.0.1:1521/FREEPDB1")


def test_the_rows_are_json_safe_so_the_raw_layer_can_write_them():
    records = OracleSource(connect=recorded_connection()).execute(None)
    text = json.dumps(records)                      # would raise on a datetime
    assert '"UPDATED_AT": "2026-12-' in text        # DATE arrived as ISO text
    first = records[0]
    assert isinstance(first["UNIT_PRICE"], float)
    assert isinstance(first["STOCK_QTY"], int)
    assert set(first) == {"PART_NUMBER", "MANUFACTURER", "CATEGORY", "LIFECYCLE",
                          "UNIT_PRICE", "STOCK_QTY", "SUPPLIER", "UPDATED_AT", "_source"}


def test_decimals_and_dates_are_converted():
    assert _json_safe(Decimal("11.745")) == 11.745
    assert _json_safe(datetime(2026, 12, 3, 0, 0)) == "2026-12-03T00:00:00"
    assert _json_safe(b"PN-1000") == "PN-1000"
    assert _json_safe(None) is None


def test_it_fetches_in_batches():
    source = OracleSource(connect=recorded_connection(), batch_size=7)
    records = source.execute(None)
    assert len(records) == ROWS_IN_TABLE
    assert source.batch_size == 7


def test_a_second_supplier_row_for_the_same_part_is_read_too():
    records = OracleSource(connect=recorded_connection()).execute(None)
    suppliers = {record["SUPPLIER"] for record in records if record["PART_NUMBER"] == "SP-9000"}
    assert suppliers == {"DigiKey", "Arrow Electronics"}


# -- the schema --------------------------------------------------------------

def test_the_oracle_rows_normalize_like_the_other_sources():
    records = OracleSource(connect=recorded_connection()).execute(None)
    canonical = NormalizeStage().execute(records)

    assert len(canonical) == ROWS_IN_TABLE
    assert {record["source"] for record in canonical} == {"oracle"}
    by_part = {record["part_number"]: record for record in canonical}

    # lower case part numbers are upper-cased by the schema, like everywhere else
    assert "SP-9060" in by_part
    # a manufacturer alias and a lower case category
    assert by_part["SP-9002"]["manufacturer"] == "TI"
    assert by_part["SP-9006"]["category"] == "Op-Amp"
    # a status the warehouse does not know survives normalization, and the cleaning
    # stage is what flags it
    assert by_part["SP-9005"]["lifecycle"] == "Last Time Buy"
    # a missing price stays missing here; the cleaning stage fills it
    assert by_part["SP-9003"]["price_usd"] is None


# -- what happens when something is wrong ------------------------------------

def test_a_missing_driver_says_how_to_install_it(monkeypatch):
    monkeypatch.setitem(sys.modules, "oracledb", None)
    with pytest.raises(StageError, match="pip install"):
        OracleSource().execute(None)


def test_an_unreachable_database_says_how_to_start_it():
    def refuse(**kwargs):
        raise RuntimeError("DPY-6005: cannot connect to database")

    with pytest.raises(StageError, match="docker compose up -d"):
        OracleSource(connect=refuse).execute(None)


def test_a_table_that_was_never_created_says_to_reseed():
    connect = recorded_connection(
        fail_on_execute=RuntimeError("ORA-00942: table or view does not exist"))
    with pytest.raises(StageError, match="down -v"):
        OracleSource(connect=connect).execute(None)


def test_a_query_that_misses_a_column_is_reported():
    columns = ["PART_NUMBER", "MANUFACTURER", "CATEGORY", "UNIT_PRICE"]
    connect = lambda **kwargs: FakeConnection(columns, [])  # noqa: E731
    with pytest.raises(StageError, match="LIFECYCLE"):
        OracleSource(connect=connect).execute(None)


def test_a_bad_table_name_is_refused_before_any_query():
    with pytest.raises(ValueError, match="table name"):
        OracleSource(table="SUPPLIER_PARTS; DROP TABLE users")


# -- the pipeline with three sources -----------------------------------------

def test_three_sources_clean_to_the_expected_numbers():
    stage = CleanStage()
    rows = stage.execute(NormalizeStage().execute(raw_from_all_three_sources()))

    assert stage.report == EXPECTED_REPORT
    assert len(rows) == EXPECTED_REPORT["rows_out"]
    assert "335 out" in stage.summary()


def test_the_supplier_table_adds_parts_the_http_sources_do_not_have():
    rows = CleanStage().execute(NormalizeStage().execute(raw_from_all_three_sources()))
    supplier_only = {row["part_number"] for row in rows
                     if row["part_number"].startswith("SP-")}
    assert len(supplier_only) == 75


def test_a_part_with_no_price_in_the_api_is_covered_by_the_supplier_row():
    rows = CleanStage().execute(NormalizeStage().execute(raw_from_all_three_sources()))
    covered = [row for row in rows if row["part_number"] == "PN-1007"]
    assert len(covered) == 1
    assert covered[0]["source"] == "oracle"
    assert covered[0]["price_usd"] > 0


# -- connection helpers ------------------------------------------------------

def test_dsn_parts_reads_the_usual_shapes():
    assert dsn_parts("127.0.0.1:1521/FREEPDB1") == ("127.0.0.1", 1521)
    assert dsn_parts("db.example.com:1600/FREEPDB1") == ("db.example.com", 1600)
    assert dsn_parts("mytnsalias") == ("mytnsalias", 1521)
    assert dsn_parts("") == ("127.0.0.1", 1521)


def test_oracle_reachable_is_true_for_a_listening_port_and_false_for_a_closed_one():
    server = socket.socket()
    server.bind(("127.0.0.1", 0))
    server.listen(1)
    port = server.getsockname()[1]
    try:
        assert oracle_reachable("127.0.0.1", port) is True
    finally:
        server.close()
    assert oracle_reachable("127.0.0.1", 1) is False
