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


class FakeAdminConnection:
    """A stand-in for an admin connection to an Oracle database.

    It keeps just enough state for pipeline.oracle_seed: whether the user exists,
    whether the table exists, and the rows themselves. The statements the seeder
    sends are matched by their text, so a typo in a statement shows up as an
    unexpected statement instead of passing silently.
    """

    def __init__(self, user_exists=False, table_exists=False, rows=None, password="Supplier#2026"):
        self.user_exists = bool(user_exists)
        self.table_exists = bool(table_exists)
        self.rows = dict(rows or {})
        self.password = password
        self.statements = []
        self.committed = False
        self.closed = False

    def cursor(self):
        return FakeAdminCursor(self)

    def commit(self):
        self.committed = True

    def close(self):
        self.closed = True


class FakeAdminCursor:
    def __init__(self, connection):
        self.connection = connection
        self.result = None
        self.closed = False

    def execute(self, statement, params=None):
        text = " ".join(statement.split()).upper()
        connection = self.connection
        connection.statements.append(" ".join(statement.split()))
        if "FROM ALL_USERS" in text:
            self.result = (1 if connection.user_exists else 0,)
        elif "FROM ALL_TABLES" in text:
            self.result = (1 if connection.table_exists else 0,)
        elif text.startswith("CREATE USER"):
            connection.user_exists = True
            connection.password = statement.split("IDENTIFIED BY", 1)[1].strip().strip('"')
            self.result = None
        elif text.startswith("CREATE TABLE"):
            connection.table_exists = True
            self.result = None
        elif text.startswith("ALTER USER") and "IDENTIFIED BY" in text:
            connection.password = statement.split("IDENTIFIED BY", 1)[1].strip().strip('"')
            self.result = None
        elif text.startswith("GRANT") or (text.startswith("ALTER USER") and "QUOTA" in text):
            self.result = None
        elif "COUNT(*)" in text and "SUPPLIER_PARTS" in text:
            self.result = (len(connection.rows),)
        else:
            raise RuntimeError("unexpected statement in the fake: %s" % statement[:120])

    def executemany(self, statement, payload):
        text = " ".join(statement.split()).upper()
        self.connection.statements.append("EXECUTEMANY %s" % " ".join(statement.split())[:60])
        if not text.startswith("MERGE INTO"):
            raise RuntimeError("unexpected executemany in the fake: %s" % statement[:120])
        for row in payload:
            self.connection.rows[(row["part_number"], row["supplier"])] = dict(row)
        self.result = None

    def fetchone(self):
        return self.result

    def close(self):
        self.closed = True


def admin_connection(user_exists=False, table_exists=False, rows=None, password="Supplier#2026"):
    """A `connect` callable that returns one FakeAdminConnection, like oracledb.connect."""
    connection = FakeAdminConnection(user_exists=user_exists, table_exists=table_exists,
                                     rows=rows, password=password)

    def connect(**kwargs):
        return connection

    return connect, connection
