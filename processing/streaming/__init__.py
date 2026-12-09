"""Spark Structured Streaming ingestion (STR-01).

Kafka topic `commits.raw` -> parse/validate/dedupe -> ClickHouse `file_changes`
qua `storage.clickhouse.sink` (mode append_new, DEC-21).
"""

from __future__ import annotations

from .batch import apply_batch
from .config import StreamingConfig, StreamingConfigError
from .job import build_kafka_stream, build_query
from .parse import ParsedBatch, parse_kafka_batch

__all__ = [
    "ParsedBatch",
    "StreamingConfig",
    "StreamingConfigError",
    "apply_batch",
    "build_kafka_stream",
    "build_query",
    "parse_kafka_batch",
]