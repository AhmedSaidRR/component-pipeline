r"""Check the Oracle database, and repair it when it is not ready yet.

    .\.venv\Scripts\python.exe scripts\check_oracle.py

Three questions, in order: is the port open, does the pipeline user work, does the
table hold its 120 rows. If the user or the table is missing, this script creates
them through pipeline.oracle_seed (the same code as scripts\seed_oracle.py), so a
fresh container needs no manual SQL. Exit code 0 means the pipeline can run.

Use --no-seed to only report, without changing anything.
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from pipeline.base import StageError  # noqa: E402
from pipeline.config import load_settings  # noqa: E402
from pipeline.oracle_seed import seed  # noqa: E402
from pipeline.sources.oracle_source import (OracleSource, dsn_parts,  # noqa: E402
                                            oracle_reachable)

EXPECTED_ROWS = 120


def read_supplier_rows(settings):
    source = OracleSource(user=settings.oracle_user,
                          password=settings.oracle_password,
                          dsn=settings.oracle_dsn)
    return source.execute(None)


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Check (and repair) the Oracle database.")
    parser.add_argument("--no-seed", action="store_true",
                        help="only report; do not create the user, the table or the rows")
    args = parser.parse_args(argv)

    settings = load_settings()
    host, port = dsn_parts(settings.oracle_dsn)
    print("dsn  : %s" % settings.oracle_dsn, flush=True)
    print("user : %s" % settings.oracle_user, flush=True)
    if not oracle_reachable(host, port):
        print("port : nothing is listening on %s:%d" % (host, port), flush=True)
        print("", flush=True)
        print("Start the database first (Docker Desktop has to be running):", flush=True)
        print("  cd docker\\oracle", flush=True)
        print("  docker compose up -d", flush=True)
        print("  docker compose logs -f oracle    # wait for: DATABASE IS READY TO USE!", flush=True)
        return 1
    print("port : %s:%d answers" % (host, port), flush=True)

    records = None
    error = None
    try:
        records = read_supplier_rows(settings)
    except StageError as exc:
        error = exc

    if error is not None and not args.no_seed:
        print("", flush=True)
        print("the pipeline user or the table is not ready yet, creating what is missing:", flush=True)
        try:
            result = seed(admin_user=settings.oracle_admin_user,
                          admin_password=settings.oracle_admin_password,
                          dsn=settings.oracle_dsn,
                          app_user=settings.oracle_user,
                          app_password=settings.oracle_password,
                          reset_password="ORA-01017" in str(error),
                          log=lambda message: print("  %s" % message, flush=True))
        except StageError as exc:
            print("FAILED: %s" % exc, flush=True)
            return 1
        print("  done: user created %s, table created %s, rows written %d, rows present %d"
              % (result["user_created"], result["table_created"],
                 result["rows_merged"], result["rows_present"]), flush=True)
        try:
            records = read_supplier_rows(settings)
            error = None
        except StageError as exc:
            error = exc

    if error is not None:
        print("query: failed", flush=True)
        print("       %s" % error, flush=True)
        return 1

    print("rows : %d in SUPPLIER_PARTS" % len(records), flush=True)
    for record in records[:2]:
        print("       %s" % {key: record[key]
                            for key in ("PART_NUMBER", "SUPPLIER", "UNIT_PRICE")},
              flush=True)
    if len(records) != EXPECTED_ROWS:
        print("note : expected %d rows; run scripts\\seed_oracle.py to fill the rest"
              % EXPECTED_ROWS, flush=True)
    print("", flush=True)
    print("ready: the pipeline can run", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
