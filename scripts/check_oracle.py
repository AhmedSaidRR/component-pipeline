"""Check the Oracle container before running the pipeline.

    .\.venv\Scripts\python.exe scripts\check_oracle.py

It uses the same OracleSource the pipeline uses, so a pass here means the pipeline
will get its rows. Exit code 0 means go ahead.
"""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from pipeline.base import StageError  # noqa: E402
from pipeline.config import load_settings  # noqa: E402
from pipeline.sources.oracle_source import (OracleSource, dsn_parts,  # noqa: E402
                                            oracle_reachable)


def main() -> int:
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

    source = OracleSource(user=settings.oracle_user,
                          password=settings.oracle_password,
                          dsn=settings.oracle_dsn)
    try:
        records = source.execute(None)
    except StageError as exc:
        print("query: failed", flush=True)
        print("       %s" % exc, flush=True)
        return 1
    print("rows : %d in %s" % (len(records), source.table), flush=True)
    for record in records[:2]:
        print("       %s" % {key: record[key]
                            for key in ("PART_NUMBER", "SUPPLIER", "UNIT_PRICE")},
              flush=True)
    print("", flush=True)
    print("ready: the pipeline can run", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
