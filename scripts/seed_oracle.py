r"""Create the pipeline user and fill SUPPLIER_PARTS. Safe to run any number of times.

    .\.venv\Scripts\python.exe scripts\seed_oracle.py

It logs in as the admin user (SYSTEM by default, password from ORACLE_ADMIN_PASSWORD),
then creates only what is missing: the user, the table, the rows. On a database that
is already seeded it prints that there was nothing to do, so running it twice is
harmless.
"""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from pipeline.base import StageError  # noqa: E402
from pipeline.config import load_settings  # noqa: E402
from pipeline.oracle_seed import seed  # noqa: E402


def main() -> int:
    settings = load_settings()
    print("dsn      : %s" % settings.oracle_dsn, flush=True)
    print("admin    : %s" % settings.oracle_admin_user, flush=True)
    print("app user : %s" % settings.oracle_user, flush=True)
    try:
        result = seed(admin_user=settings.oracle_admin_user,
                      admin_password=settings.oracle_admin_password,
                      dsn=settings.oracle_dsn,
                      app_user=settings.oracle_user,
                      app_password=settings.oracle_password,
                      log=lambda message: print("  %s" % message, flush=True))
    except StageError as exc:
        print("FAILED: %s" % exc, flush=True)
        return 1
    print("", flush=True)
    print("user created  : %s" % result["user_created"], flush=True)
    print("table created : %s" % result["table_created"], flush=True)
    print("rows written  : %d" % result["rows_merged"], flush=True)
    print("rows present  : %d" % result["rows_present"], flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
