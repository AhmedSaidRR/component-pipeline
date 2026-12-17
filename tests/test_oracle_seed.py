"""Tests for the seeding step: it must create what is missing and touch nothing else.

All offline. The admin connection is a fake that tracks whether the user, the table
and the rows exist, so each case here is a database in a different state.
"""
import json
import sys
from datetime import date
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))

from fake_oracle import admin_connection, load_fixture  # noqa: E402

from pipeline.base import StageError  # noqa: E402
from pipeline.oracle_seed import (COLUMNS, build_rows, create_table_sql,  # noqa: E402
                                  merge_sql, seed)

ROWS = build_rows()


def test_a_fresh_database_gets_the_user_the_table_and_the_rows():
    connect, connection = admin_connection()
    result = seed(connect=connect)

    assert result["user_created"] is True
    assert result["table_created"] is True
    assert result["rows_merged"] == 120
    assert result["rows_present"] == 120
    assert result["already_complete"] is False
    assert connection.committed is True
    assert connection.closed is True


def test_a_second_run_changes_nothing():
    connect, connection = admin_connection()
    seed(connect=connect)
    before = len(connection.statements)
    result = seed(connect=connect)

    assert result["already_complete"] is True
    assert result["rows_merged"] == 0
    assert result["user_created"] is False
    assert result["table_created"] is False
    assert result["rows_present"] == 120
    # nothing was created or written: only the three checks ran
    assert len(connection.statements) - before == 3


def test_a_user_without_a_table_only_gets_the_table():
    connect, connection = admin_connection(user_exists=True)
    result = seed(connect=connect)

    assert result["user_created"] is False
    assert result["table_created"] is True
    assert result["rows_merged"] == 120


def test_a_half_seeded_table_is_completed_without_duplicates():
    rows = {(row["PART_NUMBER"], row["SUPPLIER"]): {"part_number": row["PART_NUMBER"],
                                                    "supplier": row["SUPPLIER"]}
            for row in ROWS[:60]}
    connect, connection = admin_connection(user_exists=True, table_exists=True, rows=rows)
    result = seed(connect=connect)

    assert result["rows_merged"] == 120
    assert result["rows_present"] == 120
    assert len(connection.rows) == 120


def test_the_password_is_only_reset_when_asked():
    connect, connection = admin_connection(user_exists=True, table_exists=True)
    seed(connect=connect)
    assert not any("IDENTIFIED BY" in statement for statement in connection.statements)

    connect, connection = admin_connection(user_exists=True, table_exists=True)
    result = seed(connect=connect, reset_password=True, app_password="Another#1")
    assert result["password_reset"] is True
    assert connection.password == "Another#1"


def test_a_wrong_admin_password_says_which_variable_to_fix():
    def refuse(**kwargs):
        raise RuntimeError("ORA-01017: invalid username/password; logon denied")

    with pytest.raises(StageError, match="ORACLE_ADMIN_PASSWORD"):
        seed(connect=refuse)


def test_the_seed_rows_are_unique_on_part_and_supplier():
    keys = {(row["PART_NUMBER"], row["SUPPLIER"]) for row in ROWS}
    assert len(ROWS) == 120
    assert len(keys) == 120


def test_the_fixture_is_the_same_table_as_the_seed():
    columns, rows = load_fixture()
    assert columns == COLUMNS
    expected = [[(row[column].isoformat() if column == "UPDATED_AT" else row[column])
                 for column in COLUMNS] for row in ROWS]
    assert rows == expected


def test_the_merge_statement_upserts_on_the_primary_key():
    statement = merge_sql("pipeline")
    assert "MERGE INTO pipeline.SUPPLIER_PARTS" in statement
    assert "ON (t.PART_NUMBER = s.PART_NUMBER AND t.SUPPLIER = s.SUPPLIER)" in statement
    assert ":part_number" in statement and ":updated_at" in statement


def test_the_table_has_the_primary_key_the_merge_relies_on():
    statement = create_table_sql("pipeline")
    assert "PRIMARY KEY (PART_NUMBER, SUPPLIER)" in statement
    assert "UPDATED_AT    DATE" in statement
