"""Tên cột contract dùng chung cho normalized feed.

Tách khỏi ``feed.py`` (PySpark) để KFK-01/ML-01 có thể import mà không cần
pyspark. Parquet vật lý vẫn giữ tên cũ (``repo``, ``author_date``) cho SYNC-01.
"""

from __future__ import annotations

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

FILE_CHANGE_PHYSICAL_COLUMNS = (
    "repo",
    "commit_hash",
    "file_path",
    "author_date",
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

COMMIT_PHYSICAL_COLUMNS = (
    "repo",
    "commit_hash",
    "parent_hashes",
    "author_date",
    "author_name",
    "author_email",
    "subject",
    "body",
    "schema_version",
    "updated_at",
)


def file_change_to_contract(row: dict) -> dict:
    """Map một hàng Parquet vật lý sang contract normalized-file-change."""

    mapped = {name: row.get(name) for name in FILE_CHANGE_FEED_COLUMNS}
    mapped["repo_id"] = row.get("repo")
    mapped["committed_at"] = row.get("author_date")
    return mapped


def commit_to_contract(row: dict) -> dict:
    """Map một hàng Parquet vật lý sang contract normalized-commit."""

    mapped = {name: row.get(name) for name in COMMIT_FEED_COLUMNS}
    mapped["repo_id"] = row.get("repo")
    mapped["committed_at"] = row.get("author_date")
    return mapped