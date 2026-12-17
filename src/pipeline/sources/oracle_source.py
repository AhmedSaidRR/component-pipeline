"""Source 3: read supplier parts from Oracle with python-oracledb, in thin mode.

Thin mode means no Oracle client libraries to install: python-oracledb speaks the
database protocol itself. On Windows that is the difference between one pip install
and an afternoon of PATH variables.

Two things this source does differently from the HTTP sources:

* it takes a `connect` callable. A real run passes oracledb.connect; the tests pass
  a fake that replays tests/fixtures/supplier_parts.json, so the suite runs offline
  with no Docker and no database.
* it turns Oracle types into JSON-safe ones (NUMBER/Decimal -> float, DATE ->
  ISO text) before the rows reach the raw JSONL layer, because json.dumps knows
  nothing about datetime.
"""
from __future__ import annotations

import re
import socket
from datetime import date, datetime
from decimal import Decimal
from typing import Any, Callable, Optional

from ..base import BaseSource, StageError

#: The columns the source needs. Anything else in the table is ignored.
REQUIRED_COLUMNS = ("PART_NUMBER", "MANUFACTURER", "CATEGORY", "LIFECYCLE", "UNIT_PRICE")

#: Columns selected from the table, in the order the source expects them.
DEFAULT_COLUMNS = ("PART_NUMBER, MANUFACTURER, CATEGORY, LIFECYCLE, "
                   "UNIT_PRICE, STOCK_QTY, SUPPLIER, UPDATED_AT")

DEFAULT_PORT = 1521

_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_$.]*$")


def dsn_parts(dsn: str) -> tuple:
    """'127.0.0.1:1521/FREEPDB1' -> ('127.0.0.1', 1521). Never raises."""
    host_port = (dsn or "").split("/", 1)[0]
    host, _, port = host_port.partition(":")
    host = host or "127.0.0.1"
    try:
        return host, int(port) if port else DEFAULT_PORT
    except ValueError:
        return host, DEFAULT_PORT


def oracle_reachable(host: str, port: int, timeout: float = 0.6) -> bool:
    """True when something is listening on the port.

    This is only used to skip the live test when no database is running. It proves
    a socket opened, not that the login works: the source itself does that.
    """
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def _json_safe(value: Any) -> Any:
    """Turn the types Oracle returns into types json.dumps accepts."""
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, bytes):
        return value.decode("utf-8", "replace")
    return value


class OracleSource(BaseSource):
    """Read SUPPLIER_PARTS and return one raw record per row."""

    name = "oracle_source"

    def __init__(
        self,
        user: str = "pipeline",
        password: str = "Supplier#2026",
        dsn: str = "127.0.0.1:1521/FREEPDB1",
        table: str = "SUPPLIER_PARTS",
        query: Optional[str] = None,
        connect: Optional[Callable[..., Any]] = None,
        batch_size: int = 500,
    ) -> None:
        super().__init__()
        if not _IDENTIFIER.match(table):
            raise ValueError("table name looks wrong: %r" % table)
        self.user = user
        self.password = password
        self.dsn = dsn
        self.table = table
        self.query = query or ("SELECT %s FROM %s ORDER BY PART_NUMBER, SUPPLIER"
                               % (DEFAULT_COLUMNS, table))
        self.connect = connect
        self.batch_size = max(1, int(batch_size))
        self.rows_read = 0
        self.columns = []

    # -- connection ----------------------------------------------------------

    def _default_connect(self):
        try:
            import oracledb
        except ImportError as exc:
            raise StageError(
                "python-oracledb is not installed (%s). Run: "
                ".\\.venv\\Scripts\\python.exe -m pip install -r requirements.txt" % exc
            ) from exc
        return oracledb.connect

    def _connect(self):
        connect = self.connect or self._default_connect()
        try:
            return connect(user=self.user, password=self.password, dsn=self.dsn)
        except StageError:
            raise
        except Exception as exc:
            raise StageError(
                "could not reach Oracle at %s as %s (%s: %s). Is the container running? "
                "From the project folder:  cd docker\\oracle  then  docker compose up -d , "
                "and wait until  docker compose logs -f oracle  prints "
                "'DATABASE IS READY TO USE!'"
                % (self.dsn, self.user, type(exc).__name__, str(exc)[:160])
            ) from exc

    # -- the work ------------------------------------------------------------

    def _read_rows(self, cursor) -> list:
        records = []
        while True:
            batch = cursor.fetchmany(self.batch_size)
            if not batch:
                break
            for row in batch:
                record = {name: _json_safe(value)
                          for name, value in zip(self.columns, row)}
                record["_source"] = "oracle"
                records.append(record)
        return records

    def run(self, data: None = None) -> list:
        connection = self._connect()
        cursor = None
        records: list = []
        try:
            cursor = connection.cursor()
            try:
                cursor.execute(self.query)
            except Exception as exc:
                if "ORA-00942" in str(exc):
                    raise StageError(
                        "the table %s does not exist yet, so the seed script has not run. "
                        "Recreate the container with an empty volume: "
                        "cd docker\\oracle ; docker compose down -v ; docker compose up -d"
                        % self.table
                    ) from exc
                raise
            self.columns = [description[0] for description in (cursor.description or [])]
            missing = [name for name in REQUIRED_COLUMNS if name not in self.columns]
            if missing:
                raise StageError(
                    "the query on %s did not return %s. It returned: %s"
                    % (self.table, ", ".join(missing), ", ".join(self.columns) or "nothing"))
            records = self._read_rows(cursor)
        finally:
            if cursor is not None:
                cursor.close()
            connection.close()
        self.rows_read = len(records)
        self.log.info("read %d supplier rows from %s", self.rows_read, self.table)
        return records

    def summary(self):
        return "read %d supplier rows from %s at %s" % (self.rows_read, self.table, self.dsn)
