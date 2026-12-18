"""controller/scripts/migrate.py: the execution input it builds (no AWS calls)."""

from datetime import UTC, datetime

import migrate


def test_input_with_sql_file_and_lists(tmp_path):
    sql = tmp_path / "up.sql"
    sql.write_text("alter table notes add column tag text")
    args = migrate.parse_args([
        "--version", "2", "--sql-file", str(sql), "--tenants", "acme, globex",
        "--canary", "acme", "--wave-size", "5", "--threshold", "20",
    ])
    assert migrate.build_input(args) == {
        "version": 2,
        "sql": "alter table notes add column tag text",
        "tenants": ["acme", "globex"],
        "canary": ["acme"],
        "canary_count": 1,
        "wave_size": 5,
        "failure_threshold_pct": 20,
    }


def test_retry_input_has_no_sql():
    args = migrate.parse_args(["--version", "2", "--tenants", "acme"])
    body = migrate.build_input(args)
    assert "sql" not in body and body["tenants"] == ["acme"]


def test_execution_name():
    now = datetime(2026, 12, 18, 1, 2, 3, tzinfo=UTC)
    assert migrate.execution_name(4, now) == "migrate-v4-20261218T010203Z"
