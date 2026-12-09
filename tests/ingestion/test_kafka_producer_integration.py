"""Integration test KFK-01 với Kafka thật.

Chạy khi Kafka đang chạy và đặt KAFKA_INTEGRATION=1:

    $env:KAFKA_INTEGRATION="1"
    $env:KAFKA_BOOTSTRAP_SERVERS="localhost:9092"

Test tạo topic tạm, phát 1 commit + 2 file-change, rồi consume và kiểm tra
thứ tự/khóa/envelope; topic bị xóa sau khi xong.
"""

from __future__ import annotations

import json
import os
import time
import uuid
from datetime import datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from ingestion.kafka_producer import ProducerConfig, run
from ingestion.kafka_producer.transport import ConfluentEventTransport

pytestmark = pytest.mark.skipif(
    os.getenv("KAFKA_INTEGRATION") != "1",
    reason="Đặt KAFKA_INTEGRATION=1 và bật Kafka để chạy integration test",
)

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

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


def write_feed(root: Path) -> None:
    week = "2026-01-05"
    moment = datetime(2026, 1, 5, 10, 0)
    commits = [
        {
            "repo": "r1",
            "commit_hash": "c1",
            "parent_hashes": ["p0"],
            "author_date": moment,
            "author_name": "Alice",
            "author_email": "alice@example.com",
            "subject": "fix: bug",
            "body": "",
            "schema_version": 1,
            "updated_at": moment,
        }
    ]
    changes = [
        {
            "repo": "r1",
            "commit_hash": "c1",
            "file_path": file_path,
            "author_date": moment,
            "week_start": moment.date(),
            "author_name": "Alice",
            "author_email": "alice@example.com",
            "added_lines": 1,
            "deleted_lines": 1,
            "loc_after": 10,
            "loc_confident": True,
            "is_bugfix": None,
            "churn_type": None,
            "schema_version": 1,
            "updated_at": moment,
        }
        for file_path in ("b.py", "a.py")
    ]
    for dataset, rows, schema in (
        ("commits", commits, COMMIT_SCHEMA),
        ("file_changes", changes, CHANGE_SCHEMA),
    ):
        path = root / dataset / "repo=r1" / "year=2026" / f"week_start={week}"
        path.mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.Table.from_pylist(rows, schema=schema), path / "part-0.parquet")


def test_produce_and_consume_order_and_key(tmp_path):
    from confluent_kafka import Consumer, KafkaException, TopicPartition
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    try:
        admin.list_topics(timeout=5)
    except KafkaException as exc:  # pragma: no cover - phụ thuộc môi trường
        pytest.skip(f"Kafka không sẵn sàng: {exc}")

    topic = f"commits.raw.test.{uuid.uuid4().hex[:8]}"
    futures = admin.create_topics(
        [NewTopic(topic, num_partitions=1, replication_factor=1)]
    )
    for future in futures.values():
        future.result(timeout=10)

    consumer = None
    try:
        write_feed(tmp_path)
        config = ProducerConfig(
            bootstrap_servers=BOOTSTRAP,
            topic=topic,
            acks="all",
            idempotence=True,
            flush_timeout_s=30,
        )
        transport = ConfluentEventTransport(config)
        summary = run(
            tmp_path,
            ["r1"],
            config,
            transport=transport,
            clock=lambda: datetime(2026, 1, 5, 10, 16),
        )
        assert summary.events == 3

        consumer = Consumer(
            {
                "bootstrap.servers": BOOTSTRAP,
                "group.id": f"kfk01-{uuid.uuid4().hex[:8]}",
                "auto.offset.reset": "earliest",
                "enable.auto.commit": False,
            }
        )
        consumer.assign([TopicPartition(topic, 0, 0)])

        received: list[tuple[bytes, dict]] = []
        deadline = time.time() + 20
        while len(received) < 3 and time.time() < deadline:
            message = consumer.poll(0.5)
            if message is None:
                continue
            assert message.error() is None
            received.append((message.key(), json.loads(message.value())))

        assert len(received) == 3, f"chỉ nhận {len(received)}/3 message"
        assert [event["payload"].get("file_path") for event in (item[1] for item in received)] == [
            None,
            "a.py",
            "b.py",
        ]
        assert [event["event_type"] for _, event in received] == [
            "commit",
            "file_change",
            "file_change",
        ]
        assert all(key == b"r1" for key, _ in received)
        assert all(event["repo_id"] == "r1" for _, event in received)
        assert len({event["event_id"] for _, event in received}) == 3
    finally:
        if consumer is not None:
            consumer.close()
        try:
            admin.delete_topics([topic])
        except KafkaException:
            pass