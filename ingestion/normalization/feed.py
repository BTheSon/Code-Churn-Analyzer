"""Đọc normalized Parquet và map sang tên trường contract cho KFK-01/ML-01.

Parquet vật lý giữ tên cũ (``repo``, ``author_date``) để tương thích registry
SYNC-01. Lớp này đổi sang ``repo_id``/``committed_at`` đúng contract.
"""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

FILE_CHANGE_FEED_COLUMNS = (
    "repo_id",
    "commit_hash",
    "file_path",
    "committed_at",
    "week_start",
    "author_name",
    "author_email",
    "added_lines",
    "deleted_lines",
    "loc_after",
    "loc_confident",
    "is_bugfix",
    "churn_type",
    "schema_version",
    "updated_at",
)

COMMIT_FEED_COLUMNS = (
    "repo_id",
    "commit_hash",
    "parent_hashes",
    "committed_at",
    "author_name",
    "author_email",
    "subject",
    "body",
    "schema_version",
    "updated_at",
)


def _read_dataset(spark: SparkSession, root: Path, dataset: str) -> DataFrame:
    path = root / dataset
    if not path.is_dir():
        raise FileNotFoundError(f"Không tìm thấy normalized dataset: {path}")
    return spark.read.parquet(path.as_posix())


def load_normalized_commits(
    spark: SparkSession,
    root: Path,
    repo_id: str | None = None,
) -> DataFrame:
    """Đọc commit feed theo contract (repo_id, committed_at...)."""
    df = _read_dataset(spark, root, "commits")
    if repo_id is not None:
        df = df.filter(F.col("repo") == repo_id)
    return df.select(
        F.col("repo").alias("repo_id"),
        "commit_hash",
        "parent_hashes",
        F.col("author_date").alias("committed_at"),
        "author_name",
        "author_email",
        "subject",
        "body",
        "schema_version",
        "updated_at",
    )


def load_normalized_file_changes(
    spark: SparkSession,
    root: Path,
    repo_id: str | None = None,
) -> DataFrame:
    """Đọc file-change feed theo contract; KFK-01 tự nhóm theo ``commit_hash``."""
    df = _read_dataset(spark, root, "file_changes")
    if repo_id is not None:
        df = df.filter(F.col("repo") == repo_id)
    df = df.withColumn(
        "week_start",
        F.date_format(F.col("week_start").cast("date"), "yyyy-MM-dd"),
    )
    return df.select(
        F.col("repo").alias("repo_id"),
        "commit_hash",
        "file_path",
        F.col("author_date").alias("committed_at"),
        "week_start",
        "author_name",
        "author_email",
        "added_lines",
        "deleted_lines",
        "loc_after",
        "loc_confident",
        "is_bugfix",
        "churn_type",
        "schema_version",
        "updated_at",
    )


