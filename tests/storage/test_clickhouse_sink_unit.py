"""Unit test cho ClickHouseSink với fake client (không cần Docker)."""

from __future__ import annotations

import pytest

from storage.clickhouse.sink import (
    ClickHouseSink,
    HttpClickHouseClient,
    LedgerConflictError,
    StaleSourceError,
    ValidationError,
    WriterBusyError,
)
from storage.clickhouse.sink.values import normalize_scope, scope_hash


def file_change_row(**overrides):
    row = {
        "repo": "r1",
        "commit_hash": "h1",
        "file_path": "a.py",
        "committed_at": "2026-01-05 10:00:00",
        "author_name": "Alice",
        "author_email": "alice@example.com",
        "added_lines": 10,
        "deleted_lines": 2,
        "loc_after": 100,
        "is_bugfix": None,
        "schema_version": 1,
        "updated_at": "2026-01-05 10:00:01.000",
    }
    row.update(overrides)
    return row


def metric_row(**overrides):
    row = {
        "repo": "r1",
        "week_start": "2026-01-05",
        "file_path": "a.py",
        "churn_abs": 10.0,
        "churn_count": 1,
        "n_authors": 1,
        "updated_at": "2026-01-05 10:00:01.000",
    }
    row.update(overrides)
    return row


class FakeClient:
    def __init__(self):
        self.commands: list[str] = []
        self.queries: list[str] = []
        self.inserts: list[dict] = []
        self.ledger_batch = None
        self.busy = None
        self.latest = None
        self.anti_join_written = 0
        self.raise_on = None

    def command(self, sql: str) -> dict[str, str]:
        if self.raise_on and self.raise_on in sql:
            from storage.clickhouse.sink import ClickHouseError

            raise ClickHouseError("boom")
        self.commands.append(sql)
        if "LEFT ANTI JOIN" in sql:
            return {"written_rows": str(self.anti_join_written)}
        return {}

    def query(self, sql: str) -> list[dict]:
        self.queries.append(sql)
        if "SELECT count() AS c FROM" in sql and "LEFT ANTI JOIN" in sql:
            return [{"c": str(self.anti_join_written)}]
        if "max(source_version)" in sql:
            return [{"version": self.latest}] if self.latest else []
        if "WHERE scope_hash" in sql and "status IN" in sql:
            return [self.busy] if self.busy else []
        if "WHERE batch_id" in sql:
            return [self.ledger_batch] if self.ledger_batch else []
        return []

    def insert_rows(self, table, columns, rows):
        self.inserts.append(
            {"table": table, "columns": tuple(columns), "rows": [dict(r) for r in rows]}
        )
        return len(rows)


def make_sink() -> tuple[ClickHouseSink, FakeClient]:
    client = FakeClient()
    return ClickHouseSink(client), client


def begin(sink, mode="append_new", scope=None, **kwargs):
    return sink.begin_batch(
        batch_id=kwargs.pop("batch_id", "b1"),
        source=kwargs.pop("source", "spark_stream"),
        source_version=kwargs.pop("source_version", "2026-01-05T00:00:00Z"),
        scope=scope or {"months": ["202601"]},
        mode=mode,
        target_table=kwargs.pop("target_table", "file_changes"),
        **kwargs,
    )


def test_client_is_importable():
    assert HttpClickHouseClient is not None


def test_ensure_schema_creates_five_staging_tables():
    sink, client = make_sink()
    sink.ensure_schema()

    for name in (
        "file_changes",
        "file_week_metrics",
        "file_week_risk",
        "repo_week_entropy",
        "daily_activity",
    ):
        assert f"CREATE TABLE IF NOT EXISTS {name}_staging AS {name}" in client.commands


def test_optional_columns_default_to_null_and_empty():
    sink, client = make_sink()
    handle = begin(sink)
    row = file_change_row()
    del row["loc_after"]
    del row["is_bugfix"]
    sink.load_file_changes(handle, [row])

    row = client.inserts[0]["rows"][0]
    assert row["loc_after"] is None
    assert row["is_bugfix"] is None
    assert row["churn_type"] == ""


def test_append_new_uses_anti_join_and_does_not_rebuild_daily():
    sink, client = make_sink()
    client.anti_join_written = 1
    handle = begin(sink)
    client.commands.clear()
    result = sink.load_file_changes(handle, [file_change_row()])

    assert any("LEFT ANTI JOIN" in sql for sql in client.commands)
    assert not any("daily_activity" in sql for sql in client.commands)
    assert result.rows_written == 1


def test_upsert_partition_only_touches_batch_months_and_rebuilds_daily():
    sink, client = make_sink()
    handle = begin(sink, mode="upsert_partition", scope={"months": ["202601", "202602"]})
    rows = [
        file_change_row(commit_hash="h1", committed_at="2026-01-05 10:00:00"),
        file_change_row(commit_hash="h2", committed_at="2026-02-02 10:00:00"),
    ]
    sink.load_file_changes(handle, rows)

    commands = "\n".join(client.commands)
    assert "ALTER TABLE file_changes REPLACE PARTITION 202601 FROM file_changes_staging" in commands
    assert "ALTER TABLE file_changes REPLACE PARTITION 202602 FROM file_changes_staging" in commands
    assert "REPLACE PARTITION 202603" not in commands
    assert "ALTER TABLE daily_activity REPLACE PARTITION 202601" in commands
    assert "ALTER TABLE daily_activity REPLACE PARTITION 202602" in commands


def test_replace_scope_excludes_rows_outside_scope():
    sink, client = make_sink()
    handle = begin(
        sink,
        mode="replace_scope",
        target_table="file_week_metrics",
        source="parquet_sync",
        scope={"weeks": [{"repo": "r1", "week_start": "2026-01-05"}]},
    )
    sink.replace_table_scope(handle, "file_week_metrics", [metric_row()])

    commands = "\n".join(client.commands)
    assert "NOT IN" in commands
    assert "(repo, toString(week_start))" in commands
    assert "SELECT repo, week_start" in commands
    assert "ALTER TABLE file_week_metrics REPLACE PARTITION 202601" in commands


def test_missing_required_column_fails_and_writes_failed_ledger():
    sink, client = make_sink()
    handle = begin(sink)
    row = file_change_row()
    del row["author_email"]

    with pytest.raises(ValidationError):
        sink.load_file_changes(handle, [row])

    assert any("'failed'" in sql for sql in client.commands)


def test_duplicate_key_in_batch_is_rejected():
    sink, _ = make_sink()
    handle = begin(sink)
    with pytest.raises(ValidationError):
        sink.load_file_changes(handle, [file_change_row(), file_change_row()])


def test_week_start_must_be_monday():
    sink, _ = make_sink()
    handle = begin(
        sink,
        mode="replace_scope",
        target_table="file_week_metrics",
        scope={"weeks": [{"repo": "r1", "week_start": "2026-01-05"}]},
    )
    with pytest.raises(ValidationError):
        sink.replace_table_scope(
            handle, "file_week_metrics", [metric_row(week_start="2026-01-06")]
        )


def test_risk_score_must_be_between_zero_and_one():
    sink, _ = make_sink()
    row = {
        "repo": "r1",
        "week_start": "2026-01-05",
        "file_path": "a.py",
        "risk_score": 1.5,
        "model_version": "risk-20261209-001",
        "updated_at": "2026-01-05 10:00:01.000",
    }
    handle = begin(
        sink,
        mode="replace_scope",
        target_table="file_week_risk",
        scope={"weeks": [{"repo": "r1", "week_start": "2026-01-05"}]},
    )
    with pytest.raises(ValidationError):
        sink.replace_table_scope(handle, "file_week_risk", [row])


def test_begin_skips_committed_batch_with_same_checksum():
    sink, client = make_sink()
    client.ledger_batch = {
        "batch_id": "b1",
        "status": "committed",
        "checksum": "abc",
        "rows_written": "7",
        "source_version": "2026-01-05 00:00:00.000",
    }
    handle = begin(sink, checksum="abc")
    assert handle.skipped is True
    assert handle.rows_written == 7

    client.commands.clear()
    sink.commit_batch(handle)
    assert client.commands == []


def test_begin_conflicts_when_checksum_differs():
    sink, client = make_sink()
    client.ledger_batch = {
        "batch_id": "b1",
        "status": "committed",
        "checksum": "abc",
        "rows_written": "7",
        "source_version": "2026-01-05 00:00:00.000",
    }
    with pytest.raises(LedgerConflictError):
        begin(sink, checksum="different")


def test_begin_rejects_busy_scope():
    sink, client = make_sink()
    client.busy = {"batch_id": "other", "status": "staging"}
    with pytest.raises(WriterBusyError):
        begin(sink)


def test_begin_rejects_stale_source_unless_forced():
    sink, client = make_sink()
    client.latest = "2026-12-01 00:00:00.000"
    with pytest.raises(StaleSourceError):
        begin(
            sink,
            mode="replace_scope",
            target_table="file_week_metrics",
            scope={"weeks": [{"repo": "r1", "week_start": "2026-01-05"}]},
            source_version="2026-11-01T00:00:00Z",
        )

    handle = begin(
        sink,
        mode="replace_scope",
        target_table="file_week_metrics",
        scope={"weeks": [{"repo": "r1", "week_start": "2026-01-05"}]},
        source_version="2026-11-01T00:00:00Z",
        force=True,
    )
    assert handle.skipped is False


def test_commit_writes_committed_status():
    sink, client = make_sink()
    client.anti_join_written = 1
    handle = begin(sink)
    sink.load_file_changes(handle, [file_change_row()])
    sink.commit_batch(handle)

    assert any("'committed'" in sql for sql in client.commands)


def test_scope_hash_is_order_independent():
    from storage.clickhouse.sink import table_spec

    spec = table_spec("file_week_metrics")
    a = normalize_scope(spec, {"weeks": [{"repo": "r2", "week_start": "2026-01-12"}, {"repo": "r1", "week_start": "2026-01-05"}]})
    b = normalize_scope(spec, {"weeks": [{"repo": "r1", "week_start": "2026-01-05"}, {"repo": "r2", "week_start": "2026-01-12"}]})
    assert scope_hash(a) == scope_hash(b)