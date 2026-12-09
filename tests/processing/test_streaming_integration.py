"""Integration test STR-01: Kafka source -> Spark -> sink giả + quarantine.

Chạy riêng (không chung session với test_streaming.py vì cần Kafka connector):

    $env:STREAM_INTEGRATION="1"
    .\\processing\\.venv\\Scripts\\python.exe -m pytest tests\\processing\\test_streaming_integration.py -q

Test tạo topic tạm, phát 1 commit + 2 file-change + 1 record lỗi, chạy
`availableNow`, rồi kiểm tra sink/quarantine. Topic bị xóa sau khi xong.
"""

from __future__ import annotations

import json
import os
import uuid
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace

import pytest

from ingestion.kafka_producer.config import ProducerConfig
from ingestion.kafka_producer.events import build_commit_event, build_file_change_event
from ingestion.kafka_producer.transport import ConfluentEventTransport
from processing.spark import create_spark_session
from processing.streaming import StreamingConfig, build_query

pytestmark = pytest.mark.skipif(
    os.getenv("STREAM_INTEGRATION") != "1",
    reason="Đặt STREAM_INTEGRATION=1 và bật Kafka để chạy integration test",
)

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0"


@pytest.fixture(scope="module")
def spark():
    session = create_spark_session(
        app_name="test-streaming-integration",
        driver_memory="1g",
        shuffle_partitions=2,
        master="local[2]",
        local_dir=Path("data/_spark_tmp_test_streaming_it"),
        warehouse_dir=Path("data/_spark_warehouse_test_streaming_it"),
        extra_configs={"spark.jars.packages": PACKAGE},
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


class CollectingSink:
    def __init__(self):
        self.rows = []
        self.batches = []

    def begin_batch(self, **kwargs):
        self.batches.append(kwargs)
        return SimpleNamespace(skipped=False)

    def load_file_changes(self, handle, rows):
        collected = rows.collect()
        self.rows.extend(collected)
        return SimpleNamespace(rows_written=len(collected))

    def commit_batch(self, handle):
        pass


def _events():
    moment = datetime(2026, 1, 5, 10, 0)
    commit = build_commit_event(
        {
            "repo_id": "r1",
            "commit_hash": "c1",
            "parent_hashes": [],
            "committed_at": moment,
            "author_name": "Alice",
            "author_email": "alice@example.com",
            "subject": "fix: bug",
            "body": "",
            "schema_version": 1,
        },
        moment,
    )
    changes = [
        build_file_change_event(
            {
                "repo_id": "r1",
                "commit_hash": "c1",
                "file_path": file_path,
                "committed_at": moment,
                "author_name": "Alice",
                "author_email": "alice@example.com",
                "added_lines": 1,
                "deleted_lines": 1,
                "loc_after": 10,
                "loc_confident": True,
                "is_bugfix": None,
                "churn_type": None,
                "schema_version": 1,
            },
            moment,
        )
        for file_path in ("b.py", "a.py")
    ]
    return commit, changes


def test_stream_kafka_to_sink_and_quarantine(spark, tmp_path):
    from confluent_kafka import KafkaException
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    try:
        admin.list_topics(timeout=5)
    except KafkaException as exc:  # pragma: no cover - môi trường
        pytest.skip(f"Kafka không sẵn sàng: {exc}")

    topic = f"commits.raw.stream.{uuid.uuid4().hex[:8]}"
    for future in admin.create_topics(
        [NewTopic(topic, num_partitions=1, replication_factor=1)]
    ).values():
        future.result(timeout=10)

    try:
        commit, changes = _events()
        producer_config = ProducerConfig(
            bootstrap_servers=BOOTSTRAP, topic=topic, acks="all", idempotence=True
        )
        transport = ConfluentEventTransport(producer_config)
        transport.send(topic, "r1", json.dumps(commit).encode(), commit["event_id"])
        for event in changes:
            transport.send(topic, "r1", json.dumps(event).encode(), event["event_id"])
        # Record lỗi để kiểm tra quarantine (không phải JSON hợp lệ).
        transport.send(topic, "r1", b"{not json", "sha256:invalid")
        transport.flush(30)

        sink = CollectingSink()
        config = StreamingConfig(
            kafka_bootstrap_servers=BOOTSTRAP,
            topic=topic,
            starting_offsets="earliest",
            checkpoint_dir=tmp_path / "checkpoint",
            quarantine_root=tmp_path / "quarantine",
            query_name="stream_it",
        )
        query = build_query(spark, config, lambda: sink, once=True)
        query.awaitTermination(timeout=120)

        assert len(sink.rows) == 2
        assert {row["file_path"] for row in sink.rows} == {"a.py", "b.py"}
        assert all(row["repo"] == "r1" for row in sink.rows)
        assert all(row["commit_hash"] == "c1" for row in sink.rows)
        assert sink.batches[0]["mode"] == "append_new"
        assert sink.batches[0]["scope"] == {"months": ["202601"]}
        assert (tmp_path / "quarantine").is_dir()
    finally:
        try:
            admin.delete_topics([topic])
        except KafkaException:
            pass

def test_stream_kafka_to_clickhouse_end_to_end(spark, tmp_path):
    from confluent_kafka import KafkaException
    from confluent_kafka.admin import AdminClient, NewTopic

    from storage.clickhouse.sink import ClickHouseSink, HttpClickHouseClient

    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    try:
        admin.list_topics(timeout=5)
    except KafkaException as exc:  # pragma: no cover - môi trường
        pytest.skip(f"Kafka không sẵn sàng: {exc}")

    ch_admin = HttpClickHouseClient(
        host=os.getenv("CLICKHOUSE_HOST", "localhost"),
        port=int(os.getenv("CLICKHOUSE_HTTP_PORT", "8123")),
        username=os.getenv("CLICKHOUSE_USER", "default"),
        password=os.getenv("CLICKHOUSE_PASSWORD", ""),
        database="default",
    )
    try:
        ch_admin.ping()
    except Exception as exc:  # pragma: no cover - môi trường
        pytest.skip(f"ClickHouse không sẵn sàng: {exc}")

    topic = f"commits.raw.ch.{uuid.uuid4().hex[:8]}"
    database = f"ch_stream_it_{uuid.uuid4().hex[:6]}"
    for future in admin.create_topics(
        [NewTopic(topic, num_partitions=1, replication_factor=1)]
    ).values():
        future.result(timeout=10)
    ch_admin.command(f"CREATE DATABASE {database}")

    try:
        ch_client = HttpClickHouseClient(
            host=ch_admin.host,
            port=ch_admin.port,
            username=ch_admin.username,
            password=ch_admin.password,
            database=database,
        )
        sink = ClickHouseSink(ch_client)
        sink.ensure_schema()

        commit, changes = _events()
        producer_config = ProducerConfig(
            bootstrap_servers=BOOTSTRAP, topic=topic, acks="all", idempotence=True
        )
        transport = ConfluentEventTransport(producer_config)
        transport.send(topic, "r1", json.dumps(commit).encode(), commit["event_id"])
        for event in changes:
            transport.send(topic, "r1", json.dumps(event).encode(), event["event_id"])
        transport.flush(30)

        config = StreamingConfig(
            kafka_bootstrap_servers=BOOTSTRAP,
            topic=topic,
            starting_offsets="earliest",
            checkpoint_dir=tmp_path / "checkpoint_ch",
            quarantine_root=tmp_path / "quarantine_ch",
            query_name="stream_it_ch",
        )
        query = build_query(spark, config, lambda: ClickHouseSink(ch_client), once=True)
        query.awaitTermination(timeout=120)

        count = ch_client.query("SELECT count() AS c FROM file_changes FINAL")[0]["c"]
        assert int(count) == 2
        stamps = ch_client.query(
            "SELECT toString(committed_at) AS ts FROM file_changes FINAL LIMIT 1"
        )
        assert stamps[0]["ts"] == "2026-01-05 10:00:00"
        daily = ch_client.query(
            "SELECT uniqExactMerge(commits) AS c FROM daily_activity WHERE repo = 'r1'"
        )
        assert int(daily[0]["c"]) == 1
    finally:
        try:
            admin.delete_topics([topic])
        except KafkaException:
            pass
        ch_admin.command(f"DROP DATABASE IF EXISTS {database}")
