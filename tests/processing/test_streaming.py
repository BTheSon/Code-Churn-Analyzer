"""Unit test STR-01: parse/validate/dedupe và foreachBatch handler (không cần Kafka)."""

from __future__ import annotations

import json
import logging
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace

import pytest
from pyspark.sql import SparkSession

from ingestion.kafka_producer.events import build_commit_event, build_file_change_event
from processing.spark import create_spark_session
from processing.streaming import StreamingConfig, apply_batch, parse_kafka_batch


@pytest.fixture(scope="module")
def spark() -> SparkSession:
    session = create_spark_session(
        app_name="test-streaming",
        driver_memory="1g",
        shuffle_partitions=2,
        master="local[2]",
        local_dir=Path("data/_spark_tmp_test_streaming"),
        warehouse_dir=Path("data/_spark_warehouse_test_streaming"),
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def commit_event(commit_hash="c1", repo="r1", when=datetime(2026, 1, 5, 10, 0)):
    return build_commit_event(
        {
            "repo_id": repo,
            "commit_hash": commit_hash,
            "parent_hashes": [],
            "committed_at": when,
            "author_name": "Alice",
            "author_email": "alice@example.com",
            "subject": "fix: bug",
            "body": "",
            "schema_version": 1,
        },
        datetime(2026, 1, 5, 10, 16),
    )


def file_event(
    commit_hash="c1",
    file_path="a.py",
    repo="r1",
    when=datetime(2026, 1, 5, 10, 0),
    added=10,
    deleted=2,
):
    return build_file_change_event(
        {
            "repo_id": repo,
            "commit_hash": commit_hash,
            "file_path": file_path,
            "committed_at": when,
            "author_name": "Alice",
            "author_email": "alice@example.com",
            "added_lines": added,
            "deleted_lines": deleted,
            "loc_after": 100,
            "loc_confident": True,
            "is_bugfix": None,
            "churn_type": None,
            "schema_version": 1,
        },
        datetime(2026, 1, 5, 10, 16),
    )


def kafka_df(spark, events, include_raw=None):
    rows = []
    for index, event in enumerate(events):
        raw = include_raw[index] if include_raw is not None else json.dumps(event)
        rows.append((raw, "commits.raw", 0, index))
    return spark.createDataFrame(rows, ["value", "topic", "partition", "offset"])


class FakeSink:
    def __init__(self, skipped=False, fail_load=False):
        self.calls = []
        self.rows = []
        self.skipped = skipped
        self.fail_load = fail_load

    def begin_batch(self, **kwargs):
        self.calls.append(("begin", kwargs))
        return SimpleNamespace(skipped=self.skipped)

    def load_file_changes(self, handle, rows):
        self.calls.append(("load", None))
        if self.fail_load:
            raise RuntimeError("clickhouse down")
        self.rows = rows.collect()
        return SimpleNamespace(rows_written=len(self.rows))

    def commit_batch(self, handle):
        self.calls.append(("commit", None))


# -- parse ------------------------------------------------------------------
def test_parse_maps_valid_file_change(spark):
    parsed = parse_kafka_batch(kafka_df(spark, [file_event()]))
    rows = parsed.file_changes.collect()

    assert len(rows) == 1
    row = rows[0]
    assert row["repo"] == "r1"
    assert row["commit_hash"] == "c1"
    assert row["file_path"] == "a.py"
    assert row["added_lines"] == 10
    assert row["deleted_lines"] == 2
    assert row["loc_after"] == 100
    assert row["is_bugfix"] is None
    assert row["schema_version"] == 1
    assert row["committed_at"] == "2026-01-05T10:00:00Z"
    assert row["updated_at"] is not None
    assert parsed.commits.count() == 0
    assert parsed.invalid.count() == 0


def test_parse_commit_event_is_counted_but_not_written(spark):
    parsed = parse_kafka_batch(kafka_df(spark, [commit_event()]))
    assert parsed.file_changes.count() == 0
    assert parsed.commits.count() == 1
    assert parsed.invalid.count() == 0


def test_parse_quarantines_invalid_envelope(spark):
    bad_schema = commit_event()
    bad_schema["schema_version"] = 2
    bad_type = commit_event()
    bad_type["event_type"] = "unknown"
    missing_repo = commit_event()
    missing_repo["repo_id"] = ""
    events = [commit_event(), bad_schema, bad_type, missing_repo]
    parsed = parse_kafka_batch(
        kafka_df(
            spark,
            events,
            include_raw=[
                "{not json",
                json.dumps(bad_schema),
                json.dumps(bad_type),
                json.dumps(missing_repo),
            ],
        )
    )
    reasons = sorted(row["reason"] for row in parsed.invalid.collect())
    assert reasons == [
        "event_type_unknown",
        "json_invalid",
        "missing_repo_id",
        "schema_version_unsupported",
    ]


def test_parse_quarantines_invalid_file_change(spark):
    missing_path = file_event()
    missing_path["payload"]["file_path"] = ""
    binary = file_event()
    binary["payload"]["added_lines"] = None
    binary["payload"]["deleted_lines"] = None
    negative = file_event()
    negative["payload"]["added_lines"] = -1
    parsed = parse_kafka_batch(kafka_df(spark, [missing_path, binary, negative]))

    reasons = sorted(row["reason"] for row in parsed.invalid.collect())
    assert reasons == ["binary_or_missing_lines", "missing_file_path", "negative_lines"]
    assert parsed.file_changes.count() == 0


def test_parse_dedupes_same_key_in_batch(spark):
    parsed = parse_kafka_batch(kafka_df(spark, [file_event(), file_event()]))
    assert parsed.file_changes.count() == 1


# -- batch handler ----------------------------------------------------------
def test_apply_batch_writes_sink_and_quarantine(spark, tmp_path):
    events = [commit_event(), file_event(), file_event(file_path="b.py")]
    invalid = file_event()
    invalid["payload"]["file_path"] = ""
    df = kafka_df(spark, events + [invalid])
    sink = FakeSink()
    config = StreamingConfig(
        quarantine_root=tmp_path / "quarantine",
        checkpoint_dir=tmp_path / "checkpoint",
        query_name="file_changes_ingest",
    )

    apply_batch(
        df,
        7,
        config=config,
        sink_factory=lambda: sink,
        logger=logging.getLogger("test-streaming"),
    )

    begin = [call for call in sink.calls if call[0] == "begin"][0][1]
    assert begin["batch_id"] == "spark:file_changes_ingest:7"
    assert begin["source"] == "spark_stream"
    assert begin["mode"] == "append_new"
    assert begin["scope"] == {"months": ["202601"]}
    assert len(sink.rows) == 2
    assert [call[0] for call in sink.calls] == ["begin", "load", "commit"]
    assert (tmp_path / "quarantine" / "batch_id=7").is_dir()


def test_apply_batch_with_only_invalid_rows_does_not_call_sink(spark, tmp_path):
    bad = file_event()
    bad["payload"]["file_path"] = ""
    sink = FakeSink()
    config = StreamingConfig(
        quarantine_root=tmp_path / "quarantine", checkpoint_dir=tmp_path / "checkpoint"
    )
    apply_batch(
        kafka_df(spark, [commit_event(), bad]),
        3,
        config=config,
        sink_factory=lambda: sink,
        logger=logging.getLogger("test-streaming"),
    )
    assert sink.calls == []
    assert (tmp_path / "quarantine" / "batch_id=3").is_dir()


def test_apply_batch_propagates_sink_failure_without_commit(spark, tmp_path):
    sink = FakeSink(fail_load=True)
    config = StreamingConfig(
        quarantine_root=tmp_path / "quarantine", checkpoint_dir=tmp_path / "checkpoint"
    )
    with pytest.raises(RuntimeError):
        apply_batch(
            kafka_df(spark, [file_event()]),
            4,
            config=config,
            sink_factory=lambda: sink,
            logger=logging.getLogger("test-streaming"),
        )
    assert [call[0] for call in sink.calls] == ["begin", "load"]


def test_apply_batch_skips_already_committed_batch(spark, tmp_path):
    sink = FakeSink(skipped=True)
    config = StreamingConfig(
        quarantine_root=tmp_path / "quarantine", checkpoint_dir=tmp_path / "checkpoint"
    )
    apply_batch(
        kafka_df(spark, [file_event()]),
        5,
        config=config,
        sink_factory=lambda: sink,
        logger=logging.getLogger("test-streaming"),
    )
    assert [call[0] for call in sink.calls] == ["begin"]


# -- config -----------------------------------------------------------------
def test_config_defaults(monkeypatch):
    for name in (
        "KAFKA_BOOTSTRAP_SERVERS",
        "KAFKA_TOPIC",
        "STREAM_STARTING_OFFSETS",
        "CHECKPOINT_DIR",
        "STREAM_QUARANTINE_DIR",
        "STREAM_TRIGGER_INTERVAL",
        "STREAM_QUERY_NAME",
        "STREAM_MAX_OFFSETS_PER_TRIGGER",
        "STREAM_FAIL_ON_DATA_LOSS",
    ):
        monkeypatch.delenv(name, raising=False)
    config = StreamingConfig.from_env()
    assert config.topic == "commits.raw"
    assert config.starting_offsets == "earliest"
    assert config.max_offsets_per_trigger is None


def test_config_rejects_invalid_offsets():
    with pytest.raises(ValueError):
        StreamingConfig(starting_offsets="middle")