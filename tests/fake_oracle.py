"""A stand-in for python-oracledb that replays the recorded fixture.

OracleSource takes a `connect` callable, so a test can hand it this fake and run
the whole source offline: no Docker, no database, no network. The fake copies the
parts of the python-oracledb API the source uses (cursor.description, execute,
fetchmany, close, connection.close) and returns the same Python types a real fetch
returns: floats for NUMBER, ints for integer NUMBER, datetime for DATE.
"""
from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path

FIXTURE_PATH = Path(__file__).with_name("fixtures") / "supplier_parts.json"


def load_fixture(path=None):
    """Return (columns, rows) from the recorded fixture."""
    payload = json.loads(Path(path or FIXTURE_PATH).read_text(encoding="utf-8"))
    return payload["columns"], payload["rows"]


def _typed(columns, rows):
    """Give the JSON values the Python types Oracle would return."""
    typed = []
    for row in rows:
        record = []
        for column, value in zip(columns, row):
            if column == "UPDATED_AT" and value is not None:
                record.append(datetime.fromisoformat(value))
            elif column == "UNIT_PRICE" and value is not None:
                record.append(float(value))
            elif column == "STOCK_QTY" and value is not None:
                record.append(int(value))
            else:
                record.append(value)
        typed.append(tuple(record))
    return typed


class FakeCursor:
    def __init__(self, columns, rows, fail_on_execute=None):
        # oracledb's description is a sequence of 7-item tuples; only the name matters here.
        self.description = [(name,) + (None,) * 6 for name in columns]
        self.rows = rows
        self.fail_on_execute = fail_on_execute
        self.position = 0
        self.executed = []
        self.fetchmany_sizes = []
        self.closed = False

    def execute(self, statement, parameters=None):
        if self.fail_on_execute is not None:
            raise self.fail_on_execute
        self.executed.append(statement)
        self.position = 0

    def fetchmany(self, count=100):
        self.fetchmany_sizes.append(count)
        batch = self.rows[self.position:self.position + count]
        self.position += len(batch)
        return batch

    def fetchall(self):
        rows = self.rows[self.position:]
        self.position = len(self.rows)
        return rows

    def close(self):
        self.closed = True


class FakeConnection:
    def __init__(self, columns, rows, fail_on_execute=None):
        self.columns = columns
        self.rows = rows
        self.fail_on_execute = fail_on_execute
        self.cursors = []
        self.closed = False

    def cursor(self):
        cursor = FakeCursor(self.columns, self.rows, self.fail_on_execute)
        self.cursors.append(cursor)
        return cursor

    def close(self):
        self.closed = True


def recorded_connection(path=None, fail_on_execute=None):
    """A `connect` callable that returns the fixture, like oracledb.connect would."""
    columns, rows = load_fixture(path)

    def connect(**kwargs):
        return FakeConnection(columns, _typed(columns, rows), fail_on_execute)

    return connect
