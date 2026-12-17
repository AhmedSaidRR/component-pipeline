"""Create the pipeline user and fill SUPPLIER_PARTS, idempotently.

Why the pipeline seeds the database itself instead of relying on the container's
init hook: the Oracle Free image ships a pre-built database, so scripts under
/container-entrypoint-initdb.d/setup never run. Oracle only runs setup scripts when
it creates a database, and this image copies one in instead. The hook that does run
on every start is /container-entrypoint-initdb.d/startup, which is a bad place for a
CREATE USER: it would be retried on every restart and log an error each time.

So the seeding lives here, in ordinary Python that a test can run without Oracle.
Every step checks before it acts, and the rows are written with MERGE, which makes
the whole thing safe on a fresh database, on a half-seeded one, or twice in a row.
"""
from __future__ import annotations

import random
from datetime import date
from typing import Any, Callable, Optional

from .base import StageError

COLUMNS = ["PART_NUMBER", "MANUFACTURER", "CATEGORY", "LIFECYCLE",
           "UNIT_PRICE", "STOCK_QTY", "SUPPLIER", "UPDATED_AT"]

MANUFACTURERS = ["TI", "STMicro", "Infineon", "NXP", "Microchip", "Analog Devices"]
CATEGORIES = ["Microcontroller", "Op-Amp", "Capacitor", "Resistor", "MOSFET",
              "Voltage Regulator"]
LIFECYCLES = ["Active", "Active", "NRND", "Obsolete"]

#: Parts the JSON API already has (see scripts/mock_api.py: PN-1000 .. PN-1199).
API_OVERLAP = ["PN-%04d" % (1000 + index) for index in range(25)]

#: Supplier-only parts.
SUPPLIER_ONLY = ["SP-%04d" % (9000 + index) for index in range(60)]

#: The same supplier-only parts, offered by a second supplier.
SECOND_SUPPLIER = ["SP-%04d" % (9000 + index) for index in range(20)]

#: Stored in lower case on purpose: the normalizer upper-cases them.
LOWER_CASE = ["sp-%04d" % (9060 + index) for index in range(15)]

#: Rows that need cleaning. Each entry is (part number, column, value).
DIRTY = [
    ("SP-9003", "UNIT_PRICE", None),
    ("SP-9011", "UNIT_PRICE", None),
    ("SP-9019", "UNIT_PRICE", None),
    ("SP-9027", "UNIT_PRICE", None),
    ("SP-9035", "UNIT_PRICE", None),
    ("SP-9043", "UNIT_PRICE", None),
    ("SP-9051", "UNIT_PRICE", None),
    ("SP-9057", "UNIT_PRICE", 0),
    ("sp-9072", "UNIT_PRICE", -1.5),
    ("SP-9005", "LIFECYCLE", "Last Time Buy"),
    ("SP-9013", "LIFECYCLE", "Last Time Buy"),
    ("SP-9021", "LIFECYCLE", "Last Time Buy"),
    ("SP-9029", "LIFECYCLE", "Last Time Buy"),
    ("SP-9037", "LIFECYCLE", "Preview"),
    ("SP-9045", "LIFECYCLE", "Preview"),
    ("SP-9053", "LIFECYCLE", "Preview"),
    ("sp-9065", "LIFECYCLE", "N/A"),
    ("sp-9070", "LIFECYCLE", "N/A"),
    ("SP-9002", "MANUFACTURER", "Texas Instruments"),
    ("SP-9010", "MANUFACTURER", "st"),
    ("SP-9018", "MANUFACTURER", "Analog Devices Inc."),
    ("SP-9006", "CATEGORY", "op-amp"),
    ("SP-9014", "CATEGORY", "mosfet"),
]


def build_rows() -> list:
    """The whole table, in a fixed order, with a fixed seed.

    The seeder, the reference SQL file and the test fixture all come from here, so
    they cannot drift apart.
    """
    rng = random.Random(11)
    rows = []

    def add(part, supplier):
        rows.append({
            "PART_NUMBER": part,
            "MANUFACTURER": rng.choice(MANUFACTURERS),
            "CATEGORY": rng.choice(CATEGORIES),
            "LIFECYCLE": rng.choice(LIFECYCLES),
            "UNIT_PRICE": round(rng.uniform(0.35, 22.0), 2),
            "STOCK_QTY": rng.randint(0, 4800),
            "SUPPLIER": supplier,
            "UPDATED_AT": date(2026, 12, rng.randint(1, 15)),
        })

    for index, part in enumerate(API_OVERLAP):
        add(part, ["DigiKey", "Mouser", "Farnell"][index % 3])
    for index, part in enumerate(SUPPLIER_ONLY):
        add(part, ["DigiKey", "Mouser"][index % 2])
    for part in SECOND_SUPPLIER:
        add(part, "Arrow Electronics")
    for index, part in enumerate(LOWER_CASE):
        add(part, ["Mouser", "Farnell"][index % 2])

    by_key = {(row["PART_NUMBER"], row["SUPPLIER"]): row for row in rows}
    if len(by_key) != len(rows):
        raise RuntimeError("two rows share a part number and supplier: the primary key would fail")
    for part, column, value in DIRTY:
        for row in rows:
            if row["PART_NUMBER"] == part:
                row[column] = value
    return rows


def create_table_sql(user: str) -> str:
    return """CREATE TABLE %s.SUPPLIER_PARTS (
  PART_NUMBER   VARCHAR2(40)  NOT NULL,
  MANUFACTURER  VARCHAR2(60),
  CATEGORY      VARCHAR2(60),
  LIFECYCLE     VARCHAR2(40),
  UNIT_PRICE    NUMBER(12,4),
  STOCK_QTY     NUMBER(10),
  SUPPLIER      VARCHAR2(60)  NOT NULL,
  UPDATED_AT    DATE,
  CONSTRAINT SUPPLIER_PARTS_PK PRIMARY KEY (PART_NUMBER, SUPPLIER)
)""" % user


def merge_sql(user: str) -> str:
    """One statement that inserts a row, or updates it if the part and supplier exist."""
    binds = ", ".join(":%s AS %s" % (column.lower(), column) for column in COLUMNS)
    updates = ", ".join("t.%s = s.%s" % (column, column)
                        for column in COLUMNS if column not in ("PART_NUMBER", "SUPPLIER"))
    columns = ", ".join(COLUMNS)
    values = ", ".join("s.%s" % column for column in COLUMNS)
    return ("MERGE INTO {user}.SUPPLIER_PARTS t\n"
            "USING (SELECT {binds} FROM dual) s\n"
            "ON (t.PART_NUMBER = s.PART_NUMBER AND t.SUPPLIER = s.SUPPLIER)\n"
            "WHEN MATCHED THEN UPDATE SET {updates}\n"
            "WHEN NOT MATCHED THEN INSERT ({columns}) VALUES ({values})").format(
                user=user, binds=binds, updates=updates, columns=columns, values=values)


def _scalar(cursor, statement: str, params: Optional[dict] = None) -> Any:
    cursor.execute(statement, params or {})
    row = cursor.fetchone()
    return row[0] if row else None


def _default_connect():
    try:
        import oracledb
    except ImportError as exc:  # pragma: no cover - only without the driver installed
        raise StageError(
            "python-oracledb is not installed (%s). Run: "
            ".\\.venv\\Scripts\\python.exe -m pip install -r requirements.txt" % exc
        ) from exc
    return oracledb.connect


def seed(
    connect: Optional[Callable[..., Any]] = None,
    admin_user: str = "system",
    admin_password: str = "Oracle123456",
    dsn: str = "127.0.0.1:1521/FREEPDB1",
    app_user: str = "pipeline",
    app_password: str = "Supplier#2026",
    rows: Optional[list] = None,
    reset_password: bool = False,
    log: Optional[Callable[[str], None]] = None,
) -> dict:
    """Make the database ready. Returns what it changed; running it twice changes nothing."""
    say = log or (lambda message: None)
    table_rows = rows if rows is not None else build_rows()
    connect = connect or _default_connect()

    try:
        connection = connect(user=admin_user, password=admin_password, dsn=dsn)
    except Exception as exc:
        raise StageError(
            "could not log in as the admin user %s at %s (%s: %s). Two things to check: "
            "the container is running (cd docker\\oracle, docker compose up -d), and "
            "ORACLE_ADMIN_PASSWORD in .env matches the container's ORACLE_PWD "
            "(default Oracle123456)."
            % (admin_user, dsn, type(exc).__name__, str(exc)[:160])
        ) from exc

    result = {"user_created": False, "table_created": False, "rows_merged": 0,
              "rows_present": 0, "password_reset": False, "already_complete": False}
    owner = app_user.upper()
    cursor = None
    try:
        cursor = connection.cursor()

        user_exists = (_scalar(cursor,
                               "SELECT COUNT(*) FROM all_users WHERE username = :name",
                               {"name": owner}) or 0) > 0
        if not user_exists:
            cursor.execute('CREATE USER %s IDENTIFIED BY "%s"' % (app_user, app_password))
            cursor.execute("GRANT CREATE SESSION TO %s" % app_user)
            cursor.execute("GRANT CREATE TABLE TO %s" % app_user)
            cursor.execute("ALTER USER %s QUOTA UNLIMITED ON USERS" % app_user)
            result["user_created"] = True
            say("created the database user %s" % app_user)
        elif reset_password:
            cursor.execute('ALTER USER %s IDENTIFIED BY "%s"' % (app_user, app_password))
            result["password_reset"] = True
            say("reset the password of %s to the one in .env" % app_user)

        table_exists = (_scalar(cursor,
                                "SELECT COUNT(*) FROM all_tables "
                                "WHERE owner = :owner AND table_name = 'SUPPLIER_PARTS'",
                                {"owner": owner}) or 0) > 0
        if not table_exists:
            cursor.execute(create_table_sql(app_user))
            result["table_created"] = True
            say("created the table %s.SUPPLIER_PARTS" % app_user)

        present = _scalar(cursor, "SELECT COUNT(*) FROM %s.SUPPLIER_PARTS" % app_user) or 0
        result["rows_present"] = int(present)
        if present == len(table_rows):
            result["already_complete"] = True
            say("the table already holds all %d rows, nothing to do" % present)
        else:
            payload = [{column.lower(): row[column] for column in COLUMNS}
                       for row in table_rows]
            cursor.executemany(merge_sql(app_user), payload)
            connection.commit()
            result["rows_merged"] = len(payload)
            result["rows_present"] = int(
                _scalar(cursor, "SELECT COUNT(*) FROM %s.SUPPLIER_PARTS" % app_user) or 0)
            say("wrote %d rows, the table now holds %d" % (len(payload), result["rows_present"]))
    finally:
        if cursor is not None:
            cursor.close()
        connection.close()
    return result
