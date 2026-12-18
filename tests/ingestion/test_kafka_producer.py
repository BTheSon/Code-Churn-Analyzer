"""Unit test KFK-01: envelope, feed reader, runner, CLI (không cần Kafka)."""

from __future__ import annotations

import json
from datetime import date, datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from ingestion.kafka_producer import (
    ConfigError,
    FeedError,
    ProducerConfig,
    SendError,
    build_commit_event,
    build_file_change_event,
    encode_event,
    event_id_commit,
    event_id_file_change,
    iter_sessions,
    run,
)
from ingestion.kafka_producer.cli import main
from ingestion.kafka_producer.feed import FeedStats

COMMIT_SCHEMA = pa.schema(
    [
        ("repo", pa.string()),
        ("commit_hash", pa.string()),
        ("parent_hashes", pa.list_(pa.string())),
        ("author_date", pa.timestamp("us")),
        ("author_name", pa.string()),
        ("author_email", pa.string()),
        ("subject", pa.string()),
        ("body", pa.string()),
        ("schema_version", pa.int32()),
        ("updated_at", pa.timestamp("us")),
    ]
)

CHANGE_SCHEMA = pa.schema(
    [
        ("repo", pa.string()),
        ("commit_hash", pa.string()),
        ("file_path", pa.string()),
        ("author_date", pa.timestamp("us")),
        ("week_start", pa.date32()),
        ("author_name", pa.string()),
        ("author_email", pa.string()),
        ("added_lines", pa.int64()),
        ("deleted_lines", pa.int64()),
        ("loc_after", pa.int64()),
        ("loc_confident", pa.bool_()),
        ("is_bugfix", pa.bool_()),
        ("churn_type", pa.string()),
        ("schema_version", pa.int32()),
        ("updated_at", pa.timestamp("us")),
    ]
)


def commit_row(
    commit_hash="c1",
    repo="r1",
    when=datetime(2026, 1, 5, 10, 0),
    parents=None,
    subject="fix: bug",
):
    return {
        "repo": repo,
        "commit_hash": commit_hash,
        "parent_hashes": parents if parents is not None else ["p0"],
        "author_date": when,
        "author_name": "Alice",
        "author_email": "alice@example.com",
        "subject": subject,
        "body": "",
        "schema_version": 1,
        "updated_at": when,
    }


def change_row(
    commit_hash="c1",
    file_path="a.py",
    repo="r1",
    when=datetime(2026, 1, 5, 10, 0),
    added=10,
    deleted=2,
):
    return {
        "repo": repo,
        "commit_hash": commit_hash,
        "file_path": file_path,
        "author_date": when,
        "week_start": when.date(),
        "author_name": "Alice",
        "author_email": "alice@example.com",
        "added_lines": added,
        "deleted_lines": deleted,
        "loc_after": 100,
        "loc_confident": True,
        "is_bugfix": None,
        "churn_type": None,
        "schema_version": 1,
        "updated_at": when,
    }


def write_partition(root: Path, dataset: str, repo: str, week: str, rows, schema):
    path = root / dataset / f"repo={repo}" / f"year={week[:4]}" / f"week_start={week}"
    path.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), path / "part-0.parquet")


def write_feed(root: Path, commits, changes, repo="r1", week="2026-01-05"):
    write_partition(root, "commits", repo, week, commits, COMMIT_SCHEMA)
    write_partition(root, "file_changes", repo, week, changes, CHANGE_SCHEMA)


def contract_commit(row):
    mapped = dict(row)
    mapped["repo_id"] = mapped.pop("repo")
    mapped["committed_at"] = mapped.pop("author_date")
    return mapped


def contract_change(row):
    mapped = dict(row)
    mapped["repo_id"] = mapped.pop("repo")
    mapped["committed_at"] = mapped.pop("author_date")
    return mapped


class FakeTransport:
    def __init__(self):
        self.sent = []
        self.flushed = None

    def send(self, topic, key, value, event_id):
        self.sent.append(
            {"topic": topic, "key": key, "event_id": event_id, "event": json.loads(value)}
        )

    def flush(self, timeout):
        self.flushed = timeout


# -- events -----------------------------------------------------------------
def test_event_ids_are_deterministic():
    first = event_id_commit("r1", "abc")
    assert first == event_id_commit("r1", "abc")
    assert first.startswith("sha256:") and len(first) == len("sha256:") + 64
    assert first != event_id_commit("r1", "abd")
    assert event_id_file_change("r1", "abc", "a.py") != event_id_file_change(
        "r1", "abc", "b.py"
    )


def test_commit_event_matches_contract():
    produced = datetime(2026, 1, 5, 10, 16, 0, 123000)
    event = build_commit_event(contract_commit(commit_row()), produced)

    assert event["event_type"] == "commit"
    assert event["schema_version"] == 1
    assert event["repo_id"] == "r1"
    assert event["produced_at"] == "2026-01-05T10:16:00.123Z"
    assert event["event_id"] == event_id_commit("r1", "c1")
    assert event["payload"] == {
        "commit_hash": "c1",
        "parent_hashes": ["p0"],
        "committed_at": "2026-01-05T10:00:00Z",
        "author_name": "Alice",
        "author_email": "alice@example.com",
        "subject": "fix: bug",
        "body": "",
    }


def test_file_change_event_allows_null_label_and_binary_lines():
    row = contract_change(change_row())
    row["added_lines"] = None
    row["deleted_lines"] = None
    row["loc_confident"] = None
    event = build_file_change_event(row, datetime(2026, 1, 5, 10, 16))

    payload = event["payload"]
    assert payload["added_lines"] is None
    assert payload["deleted_lines"] is None
    assert payload["is_bugfix"] is None
    assert payload["loc_confident"] is True
    assert payload["committed_at"] == "2026-01-05T10:00:00Z"


def test_file_change_rejects_mixed_null_lines():
    row = contract_change(change_row())
    row["added_lines"] = None
    with pytest.raises(FeedError):
        build_file_change_event(row)


def test_encode_event_is_utf8_json():
    event = build_commit_event(
        contract_commit(commit_row(subject="sửa lỗi tiếng Việt")),
        datetime(2026, 1, 5, 10, 16),
    )
    payload = encode_event(event)
    assert isinstance(payload, bytes)
    assert json.loads(payload.decode("utf-8"))["payload"]["subject"] == "sửa lỗi tiếng Việt"


# -- config -----------------------------------------------------------------
def test_config_defaults(monkeypatch):
    for name in (
        "KAFKA_BOOTSTRAP_SERVERS",
        "KAFKA_TOPIC",
        "KAFKA_ACKS",
        "KAFKA_RETRIES",
        "KAFKA_IDEMPOTENCE",
        "KAFKA_SECURITY_PROTOCOL",
    ):
        monkeypatch.delenv(name, raising=False)

    config = ProducerConfig.from_env()
    assert config.topic == "commits.raw"
    assert config.acks == "all"
    assert config.idempotence is True
    assert config.to_librdkafka()["enable.idempotence"] is True


def test_config_rejects_idempotence_without_acks_all():
    with pytest.raises(ConfigError):
        ProducerConfig(acks="1", idempotence=True)


# -- feed -------------------------------------------------------------------
def test_feed_yields_commit_before_its_changes(tmp_path):
    write_feed(
        tmp_path,
        commits=[
            commit_row("c2", when=datetime(2026, 1, 6, 10, 0)),
            commit_row("c1", when=datetime(2026, 1, 5, 10, 0)),
        ],
        changes=[
            change_row("c1", "b.py"),
            change_row("c1", "a.py"),
            change_row("c2", "c.py"),
        ],
    )
    stats = FeedStats()
    sessions = list(iter_sessions(tmp_path, ["r1"], stats))

    assert [session.commit["commit_hash"] for session in sessions] == ["c1", "c2"]
    assert [change["file_path"] for change in sessions[0].changes] == ["a.py", "b.py"]
    assert stats.commits == 2
    assert stats.file_changes == 3
    assert stats.weeks == 1


def test_feed_skips_commit_without_valid_change(tmp_path):
    write_feed(
        tmp_path,
        commits=[commit_row("c1"), commit_row("c2")],
        changes=[change_row("c1", "a.py")],
    )
    stats = FeedStats()
    sessions = list(iter_sessions(tmp_path, ["r1"], stats))

    assert len(sessions) == 1
    assert sessions[0].commit["commit_hash"] == "c1"
    assert stats.skipped_commits == 1


def test_feed_rejects_orphan_file_change(tmp_path):
    write_feed(
        tmp_path,
        commits=[commit_row("c1")],
        changes=[change_row("c1", "a.py"), change_row("cX", "b.py")],
    )
    with pytest.raises(FeedError):
        list(iter_sessions(tmp_path, ["r1"]))


def test_feed_rejects_duplicate_change_key(tmp_path):
    write_feed(
        tmp_path,
        commits=[commit_row("c1")],
        changes=[change_row("c1", "a.py"), change_row("c1", "a.py")],
    )
    with pytest.raises(FeedError):
        list(iter_sessions(tmp_path, ["r1"]))


# -- runner -----------------------------------------------------------------
def test_run_sends_commit_then_changes_with_repo_key(tmp_path):
    write_feed(
        tmp_path,
        commits=[commit_row("c1")],
        changes=[change_row("c1", "b.py"), change_row("c1", "a.py")],
    )
    transport = FakeTransport()
    config = ProducerConfig(topic="commits.raw")
    summary = run(
        tmp_path,
        ["r1"],
        config,
        transport=transport,
        clock=lambda: datetime(2026, 1, 5, 10, 16),
    )

    assert summary.events == 3
    assert transport.flushed == config.flush_timeout_s
    assert [item["event"]["event_type"] for item in transport.sent] == [
        "commit",
        "file_change",
        "file_change",
    ]
    assert all(item["key"] == "r1" for item in transport.sent)
    assert all(item["topic"] == "commits.raw" for item in transport.sent)
    assert [item["event"]["payload"]["file_path"] for item in transport.sent[1:]] == [
        "a.py",
        "b.py",
    ]


def test_run_dry_run_does_not_send(tmp_path):
    write_feed(tmp_path, [commit_row("c1")], [change_row("c1", "a.py")])
    summary = run(tmp_path, ["r1"], ProducerConfig(), transport=None, dry_run=True)

    assert summary.events == 2
    assert summary.sample_event is not None
    assert summary.sample_event["event_type"] == "commit"


def test_run_propagates_flush_error(tmp_path):
    write_feed(tmp_path, [commit_row("c1")], [change_row("c1", "a.py")])

    class BrokenTransport(FakeTransport):
        def flush(self, timeout):
            raise SendError("mất kết nối")

    with pytest.raises(SendError):
        run(tmp_path, ["r1"], ProducerConfig(), transport=BrokenTransport())


# -- CLI --------------------------------------------------------------------
def test_cli_dry_run_returns_zero(tmp_path, capsys):
    write_feed(tmp_path, [commit_row("c1")], [change_row("c1", "a.py")])
    code = main(
        ["--repo", "r1", "--output-root", str(tmp_path), "--dry-run", "--log-level", "ERROR"]
    )
    captured = capsys.readouterr()
    assert code == 0
    assert "Dry-run" in captured.out


def test_cli_unknown_repo_returns_two(tmp_path):
    write_feed(tmp_path, [commit_row("c1")], [change_row("c1", "a.py")])
    code = main(
        ["--repo", "missing", "--output-root", str(tmp_path), "--dry-run", "--log-level", "ERROR"]
    )
    assert code == 2


def test_cli_missing_root_returns_two(tmp_path):
    code = main(
        ["--output-root", str(tmp_path / "nope"), "--dry-run", "--log-level", "ERROR"]
    )
    assert code == 2


def test_cli_config_error_returns_two(tmp_path, monkeypatch):
    monkeypatch.setenv("KAFKA_IDEMPOTENCE", "true")
    write_feed(tmp_path, [commit_row("c1")], [change_row("c1", "a.py")])
    code = main(
        [
            "--repo",
            "r1",
            "--output-root",
            str(tmp_path),
            "--dry-run",
            "--acks",
            "1",
            "--log-level",
            "ERROR",
        ]
    )
    assert code == 2


def test_iter_sessions_fills_repo_and_week_from_hive_partition(tmp_path):
    write_feed(tmp_path, [commit_row("c1")], [change_row("c1", "a.py")])
    for dataset in ("commits", "file_changes"):
        p = tmp_path / dataset / "repo=r1" / "year=2026" / "week_start=2026-01-05" / "part-0.parquet"
        tbl = pq.read_table(p)
        drop_cols = [c for c in ("repo", "week_start") if c in tbl.column_names]
        pq.write_table(tbl.drop(drop_cols), p)

    sessions = list(iter_sessions(tmp_path, ["r1"]))
    assert len(sessions) == 1
    assert sessions[0].repo_id == "r1"
    assert sessions[0].commit["repo_id"] == "r1"
    assert sessions[0].changes[0]["repo_id"] == "r1"
    assert str(sessions[0].changes[0]["week_start"]) == "2026-01-05"