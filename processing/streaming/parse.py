"""Parse/validate Kafka message thành file_changes, commit events và invalid."""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from .schema import EVENT_SCHEMA, EVENT_TYPES, SUPPORTED_SCHEMA_VERSION

INVALID_SCHEMA = StructType(
    [
        StructField("raw_value", StringType()),
        StructField("kafka_topic", StringType()),
        StructField("kafka_partition", StringType()),
        StructField("kafka_offset", StringType()),
        StructField("reason", StringType()),
    ]
)

KEY = ("repo", "commit_hash", "file_path")


@dataclass(frozen=True)
class ParsedBatch:
    file_changes: DataFrame
    commits: DataFrame
    invalid: DataFrame


def _invalid_frame(df: DataFrame, reason_column: str) -> DataFrame:
    return df.select(
        F.col("raw_value"),
        F.col("kafka_topic"),
        F.col("kafka_partition").cast("string").alias("kafka_partition"),
        F.col("kafka_offset").cast("string").alias("kafka_offset"),
        F.col(reason_column).alias("reason"),
    )


def parse_kafka_batch(df: DataFrame) -> ParsedBatch:
    """Tách batch Kafka thành ba DataFrame, không collect dữ liệu."""

    for column in ("value", "topic", "partition", "offset"):
        if column not in df.columns:
            raise ValueError(f"Batch Kafka thiếu cột {column}")

    source = df.select(
        F.col("value").cast("string").alias("raw_value"),
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
    ).withColumn("event", F.from_json(F.col("raw_value"), EVENT_SCHEMA))

    repo_id = F.col("event.repo_id")
    envelope_error = (
        F.when(
            F.col("raw_value").isNull()
            | F.col("event").isNull()
            | F.col("event.schema_version").isNull(),
            F.lit("json_invalid"),
        )
        .when(
            F.col("event.schema_version") != F.lit(SUPPORTED_SCHEMA_VERSION),
            F.lit("schema_version_unsupported"),
        )
        .when(
            ~F.col("event.event_type").isin(*EVENT_TYPES),
            F.lit("event_type_unknown"),
        )
        .when(repo_id.isNull() | (F.trim(repo_id) == ""), F.lit("missing_repo_id"))
        .otherwise(F.lit(None).cast("string"))
    )
    parsed = source.withColumn("envelope_error", envelope_error)

    # --- file_change --------------------------------------------------------
    file_events = parsed.filter(
        F.col("envelope_error").isNull() & (F.col("event.event_type") == "file_change")
    ).withColumn(
        "committed_at_ts", F.to_timestamp(F.col("event.payload.committed_at"))
    )
    added = F.col("event.payload.added_lines")
    deleted = F.col("event.payload.deleted_lines")
    file_error = (
        F.when(
            F.col("event.payload.commit_hash").isNull()
            | (F.trim(F.col("event.payload.commit_hash")) == ""),
            F.lit("missing_commit_hash"),
        )
        .when(
            F.col("event.payload.file_path").isNull()
            | (F.trim(F.col("event.payload.file_path")) == ""),
            F.lit("missing_file_path"),
        )
        .when(
            ~F.col("event.payload.committed_at").rlike(
                r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?Z$"
            ),
            F.lit("invalid_committed_at"),
        )
        .when(F.col("committed_at_ts").isNull(), F.lit("invalid_committed_at"))
        .when(added.isNull() | deleted.isNull(), F.lit("binary_or_missing_lines"))
        .when((added < 0) | (deleted < 0), F.lit("negative_lines"))
        .otherwise(F.lit(None).cast("string"))
    )
    file_events = file_events.withColumn("file_error", file_error)

    valid_files = file_events.filter(F.col("file_error").isNull()).select(
        F.col("event.repo_id").alias("repo"),
        F.col("event.payload.commit_hash").alias("commit_hash"),
        F.col("event.payload.file_path").alias("file_path"),
        # Giữ ISO-8601 UTC dạng chuỗi; sink tự parse sang DateTime UTC.
        # Tránh lệch múi giờ của to_timestamp trên Windows/JVM default TZ.
        F.col("event.payload.committed_at").alias("committed_at"),
        F.coalesce(F.col("event.payload.author_name"), F.lit("")).alias("author_name"),
        F.coalesce(F.col("event.payload.author_email"), F.lit("")).alias("author_email"),
        added.alias("added_lines"),
        deleted.alias("deleted_lines"),
        F.col("event.payload.loc_after").alias("loc_after"),
        F.col("event.payload.is_bugfix").alias("is_bugfix"),
        F.col("event.payload.churn_type").alias("churn_type"),
        F.col("event.schema_version").alias("schema_version"),
        F.current_timestamp().alias("updated_at"),
    ).dropDuplicates(list(KEY))

    # --- commit -------------------------------------------------------------
    commit_events = parsed.filter(
        F.col("envelope_error").isNull() & (F.col("event.event_type") == "commit")
    )
    commit_error = (
        F.when(
            F.col("event.payload.commit_hash").isNull()
            | (F.trim(F.col("event.payload.commit_hash")) == ""),
            F.lit("missing_commit_hash"),
        )
        .otherwise(F.lit(None).cast("string"))
    )
    commit_events = commit_events.withColumn("commit_error", commit_error)

    # --- invalid ------------------------------------------------------------
    invalid = _invalid_frame(
        parsed.filter(F.col("envelope_error").isNotNull()), "envelope_error"
    )
    invalid_files = _invalid_frame(
        file_events.filter(F.col("file_error").isNotNull()), "file_error"
    )
    invalid_commits = _invalid_frame(
        commit_events.filter(F.col("commit_error").isNotNull()), "commit_error"
    )
    invalid = invalid.unionByName(invalid_files).unionByName(invalid_commits)

    return ParsedBatch(
        file_changes=valid_files,
        commits=commit_events.filter(F.col("commit_error").isNull()),
        invalid=invalid,
    )