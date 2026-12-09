"""Integration test CH-01 với ClickHouse thật.

Chạy khi có ClickHouse 24.3 (ví dụ deploy/docker-compose.yml) và đặt:

    CLICKHOUSE_INTEGRATION=1
    CLICKHOUSE_HOST=localhost
    CLICKHOUSE_HTTP_PORT=8123

Test tạo database riêng ``ch_sink_it`` và drop sau khi xong; không đụng dữ liệu
của database khác.
"""

from __future__ import annotations

import os

import pytest

from storage.clickhouse.sink import (
    ClickHouseError,
    ClickHouseSink,
    HttpClickHouseClient,
    StaleSourceError,
    ValidationError,
    WriterBusyError,
)
from storage.clickhouse.sink.ledger import write_ledger
from storage.clickhouse.sink.tables import table_spec
from storage.clickhouse.sink.values import normalize_scope, scope_hash

pytestmark = pytest.mark.skipif(
    os.getenv("CLICKHOUSE_INTEGRATION") != "1",
    reason="Đặt CLICKHOUSE_INTEGRATION=1 và bật ClickHouse để chạy integration test",
)

DATABASE = "ch_sink_it"


def make_client(database: str = "default") -> HttpClickHouseClient:
    return HttpClickHouseClient(
        host=os.getenv("CLICKHOUSE_HOST", "localhost"),
        port=int(os.getenv("CLICKHOUSE_HTTP_PORT", "8123")),
        username=os.getenv("CLICKHOUSE_USER", "default"),
        password=os.getenv("CLICKHOUSE_PASSWORD", ""),
        database=database,
        timeout=30.0,
    )


@pytest.fixture(scope="module")
def ch():
    admin = make_client("default")
    try:
        admin.ping()
    except ClickHouseError as exc:  # pragma: no cover - phụ thuộc môi trường
        pytest.skip(f"ClickHouse không sẵn sàng: {exc}")

    admin.command(f"DROP DATABASE IF EXISTS {DATABASE}")
    admin.command(f"CREATE DATABASE {DATABASE}")
    client = make_client(DATABASE)
    sink = ClickHouseSink(client)
    sink.ensure_schema()
    try:
        yield client, sink
    finally:
        admin.command(f"DROP DATABASE IF EXISTS {DATABASE}")


def scalar(client, sql: str):
    rows = client.query(sql)
    return list(rows[0].values())[0] if rows else None


def file_change(
    repo="r1",
    commit_hash="h1",
    file_path="a.py",
    added=10,
    deleted=2,
    updated_at="2026-01-05 10:00:01.000",
):
    return {
        "repo": repo,
        "commit_hash": commit_hash,
        "file_path": file_path,
        "committed_at": "2026-01-05 10:00:00",
        "author_name": "Alice",
        "author_email": "alice@example.com",
        "added_lines": added,
        "deleted_lines": deleted,
        "loc_after": 100,
        "is_bugfix": None,
        "schema_version": 1,
        "updated_at": updated_at,
    }


def metric(repo="r1", week="2026-01-05", churn=10.0):
    return {
        "repo": repo,
        "week_start": week,
        "file_path": "a.py",
        "churn_abs": churn,
        "churn_count": 1,
        "n_authors": 1,
        "updated_at": "2026-01-05 10:00:01.000",
    }


def begin(sink, batch_id, mode, scope, target="file_changes", source_version="2026-01-05T00:00:00Z", **kwargs):
    return sink.begin_batch(
        batch_id=batch_id,
        source="parquet_sync",
        source_version=source_version,
        scope=scope,
        mode=mode,
        target_table=target,
        **kwargs,
    )


def test_append_new_is_idempotent_and_mv_not_inflated(ch):
    client, sink = ch
    rows = [file_change(), file_change(commit_hash="h1", file_path="b.py", added=1, deleted=1)]

    handle = begin(sink, "it-append-1", "append_new", {"months": ["202601"]})
    result = sink.load_file_changes(handle, rows)
    sink.commit_batch(handle)
    assert result.rows_written == 2

    assert int(scalar(client, "SELECT count() AS c FROM file_changes FINAL")) >= 2

    # Cùng batch: ledger đã committed -> skip, không ghi lại.
    again = begin(sink, "it-append-1", "append_new", {"months": ["202601"]})
    assert again.skipped is True
    sink.commit_batch(again)

    # Batch khác, cùng dữ liệu: anti-join không ghi thêm, MV không cộng lặp.
    replay = begin(sink, "it-append-2", "append_new", {"months": ["202601"]})
    replay_result = sink.load_file_changes(replay, rows)
    sink.commit_batch(replay)
    assert replay_result.rows_written == 0

    repo_count = int(
        scalar(client, "SELECT count() AS c FROM file_changes FINAL WHERE repo = 'r1'")
    )
    assert repo_count == 2
    assert int(
        scalar(
            client,
            "SELECT uniqExactMerge(commits) AS c FROM daily_activity "
            "WHERE repo = 'r1' AND day = '2026-01-05' AND author_email = 'alice@example.com'",
        )
    ) == 1
    assert float(
        scalar(
            client,
            "SELECT sum(added) AS a FROM daily_activity "
            "WHERE repo = 'r1' AND day = '2026-01-05' AND author_email = 'alice@example.com'",
        )
    ) == 11.0


def test_upsert_partition_replaces_newer_version(ch):
    client, sink = ch
    handle = begin(sink, "it-upsert-1", "upsert_partition", {"months": ["202601"]})
    sink.load_file_changes(handle, [file_change(repo="u1", added=10, deleted=2)])
    sink.commit_batch(handle)

    handle = begin(
        sink,
        "it-upsert-2",
        "upsert_partition",
        {"months": ["202601"]},
        source_version="2026-01-06T00:00:00Z",
    )
    sink.load_file_changes(
        handle,
        [file_change(repo="u1", added=12, deleted=3, updated_at="2026-01-05 10:00:02.000")],
    )
    sink.commit_batch(handle)

    assert int(
        scalar(
            client,
            "SELECT added_lines AS a FROM file_changes FINAL "
            "WHERE repo = 'u1' ORDER BY updated_at DESC LIMIT 1",
        )
    ) == 12
    assert float(
        scalar(
            client,
            "SELECT sum(added) AS a FROM daily_activity WHERE repo = 'u1' AND day = '2026-01-05'",
        )
    ) == 12.0


def test_replace_scope_does_not_touch_other_repo(ch):
    client, sink = ch
    for batch_id, repo, churn in (
        ("it-scope-1", "s1", 10.0),
        ("it-scope-2", "s2", 20.0),
        ("it-scope-3", "s1", 99.0),
    ):
        handle = begin(
            sink,
            batch_id,
            "replace_scope",
            {"weeks": [{"repo": repo, "week_start": "2026-01-05"}]},
            target="file_week_metrics",
            source_version=f"2026-12-0{batch_id[-1]}T00:00:00Z",
        )
        sink.replace_table_scope(handle, "file_week_metrics", [metric(repo=repo, churn=churn)])
        sink.commit_batch(handle)

    assert float(
        scalar(client, "SELECT churn_abs AS c FROM file_week_metrics FINAL WHERE repo = 's1'")
    ) == 99.0
    assert float(
        scalar(client, "SELECT churn_abs AS c FROM file_week_metrics FINAL WHERE repo = 's2'")
    ) == 20.0


def test_missing_required_column_marks_ledger_failed(ch):
    client, sink = ch
    handle = begin(sink, "it-fail-1", "append_new", {"months": ["202601"]})
    row = file_change(repo="f1")
    del row["author_email"]

    with pytest.raises(ValidationError):
        sink.load_file_changes(handle, [row])

    assert (
        scalar(
            client,
            "SELECT status AS s FROM _sync_ledger FINAL WHERE batch_id = 'it-fail-1'",
        )
        == "failed"
    )


def test_stale_source_is_rejected(ch):
    client, sink = ch
    handle = begin(
        sink,
        "it-stale-1",
        "replace_scope",
        {"weeks": [{"repo": "v1", "week_start": "2026-01-05"}]},
        target="repo_week_entropy",
        source_version="2026-12-05T00:00:00Z",
    )
    sink.replace_table_scope(
        handle,
        "repo_week_entropy",
        [
            {
                "repo": "v1",
                "week_start": "2026-01-05",
                "n_files": 1,
                "total_churn": 10.0,
                "entropy_raw": 0.0,
                "entropy_norm": 0.0,
                "updated_at": "2026-01-05 10:00:01.000",
            }
        ],
    )
    sink.commit_batch(handle)

    with pytest.raises(StaleSourceError):
        begin(
            sink,
            "it-stale-2",
            "replace_scope",
            {"weeks": [{"repo": "v1", "week_start": "2026-01-05"}]},
            target="repo_week_entropy",
            source_version="2026-12-01T00:00:00Z",
        )


def test_writer_busy_for_same_scope(ch):
    client, sink = ch
    from datetime import datetime

    digest = scope_hash(
        normalize_scope(table_spec("file_changes"), {"months": ["202601"]})
    )
    write_ledger(
        client,
        batch_id="it-busy-0",
        source="parquet_sync",
        target_table="file_changes",
        mode="append_new",
        scope_hash=digest,
        status="staging",
        source_version=datetime(2026, 1, 5),
        started_at=datetime(2026, 1, 5),
    )
    with pytest.raises(WriterBusyError):
        begin(sink, "it-busy-1", "append_new", {"months": ["202601"]})

    # Giải phóng scope để các test sau không bị chặn.
    write_ledger(
        client,
        batch_id="it-busy-0",
        source="parquet_sync",
        target_table="file_changes",
        mode="append_new",
        scope_hash=digest,
        status="failed",
        source_version=datetime(2026, 1, 5),
        error="release scope",
        started_at=datetime(2026, 1, 5),
        finished_at=datetime(2026, 1, 5),
    )


def test_crash_between_load_and_commit_is_safe_to_rerun(ch):
    client, sink = ch
    rows = [file_change(repo="c1", commit_hash="c-h1", file_path="c.py")]

    first = begin(sink, "it-crash-1", "append_new", {"months": ["202601"]})
    sink.load_file_changes(first, rows)
    # Giả lập crash: không gọi commit_batch.

    second = begin(sink, "it-crash-1", "append_new", {"months": ["202601"]})
    result = sink.load_file_changes(second, rows)
    sink.commit_batch(second)

    assert result.rows_written == 0
    assert (
        int(scalar(client, "SELECT count() AS c FROM file_changes FINAL WHERE repo = 'c1'")) == 1
    )