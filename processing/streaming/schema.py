"""Schema JSON cho envelope Kafka và payload hai loại event (contract KFK-01)."""

from __future__ import annotations

from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

PAYLOAD_SCHEMA = StructType(
    [
        StructField("commit_hash", StringType()),
        StructField("file_path", StringType()),
        StructField("committed_at", StringType()),
        StructField("author_name", StringType()),
        StructField("author_email", StringType()),
        StructField("added_lines", LongType()),
        StructField("deleted_lines", LongType()),
        StructField("loc_after", LongType()),
        StructField("loc_confident", BooleanType()),
        StructField("is_bugfix", BooleanType()),
        StructField("churn_type", StringType()),
        # Chỉ có ở event `commit`
        StructField("parent_hashes", ArrayType(StringType())),
        StructField("subject", StringType()),
        StructField("body", StringType()),
    ]
)

EVENT_SCHEMA = StructType(
    [
        StructField("event_type", StringType()),
        StructField("event_id", StringType()),
        StructField("schema_version", IntegerType()),
        StructField("produced_at", StringType()),
        StructField("repo_id", StringType()),
        StructField("payload", PAYLOAD_SCHEMA),
    ]
)

EVENT_TYPES = ("commit", "file_change")
SUPPORTED_SCHEMA_VERSION = 1

# Cột ghi vào bảng ClickHouse file_changes (không có loc_confident).
FILE_CHANGES_COLUMNS = (
    "repo",
    "commit_hash",
    "file_path",
    "committed_at",
    "author_name",
    "author_email",
    "added_lines",
    "deleted_lines",
    "loc_after",
    "is_bugfix",
    "churn_type",
    "schema_version",
    "updated_at",
)