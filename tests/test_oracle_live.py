"""One test that talks to a real Oracle container.

It is skipped when nothing is listening on the DSN, the same way the Spark test is
skipped without Java, so the suite still passes on a machine with no Docker.

    cd docker/oracle ; docker compose up -d     # then run pytest again
"""
import os

import pytest

pytest.importorskip("oracledb", reason="python-oracledb is not installed")

from pipeline.sources.oracle_source import (OracleSource, dsn_parts,  # noqa: E402
                                            oracle_reachable)

DSN = os.getenv("ORACLE_DSN", "127.0.0.1:1521/FREEPDB1")
USER = os.getenv("ORACLE_USER", "pipeline")
PASSWORD = os.getenv("ORACLE_PASSWORD", "Supplier#2026")
HOST, PORT = dsn_parts(DSN)

pytestmark = pytest.mark.skipif(
    not oracle_reachable(HOST, PORT),
    reason="no Oracle listening on %s:%d (start it with: cd docker/oracle and docker compose up -d)"
           % (HOST, PORT),
)


def test_the_live_table_holds_the_seeded_rows():
    source = OracleSource(user=USER, password=PASSWORD, dsn=DSN)
    records = source.execute(None)

    assert records, "SUPPLIER_PARTS is empty: the seed script did not run"
    assert len(records) == 120, "expected the 120 seeded rows, found %d" % len(records)
    assert {record["_source"] for record in records} == {"oracle"}
    assert all(record["PART_NUMBER"] for record in records)
    assert {"PART_NUMBER", "UNIT_PRICE", "SUPPLIER"} <= set(records[0])
