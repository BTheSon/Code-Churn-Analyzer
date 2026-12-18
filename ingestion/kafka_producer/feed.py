"""Đọc normalized Parquet (data/cleaned) thành các session commit + file-change.

Không dùng Spark: pyarrow đọc trực tiếp từng partition tuần, nên bộ nhớ bị chặn
theo tuần và producer chạy được trong ingestion/.venv.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Iterable, Iterator, Sequence

import pyarrow.dataset as ds

from ingestion.normalization.columns import (
    COMMIT_PHYSICAL_COLUMNS,
    FILE_CHANGE_PHYSICAL_COLUMNS,
    commit_to_contract,
    file_change_to_contract,
)

from .errors import FeedError
from .events import to_utc_datetime

LOGGER = logging.getLogger(__name__)

DATASETS = ("commits", "file_changes")


@dataclass
class FeedStats:
    repos: int = 0
    weeks: int = 0
    commits: int = 0
    file_changes: int = 0
    skipped_commits: int = 0


@dataclass(frozen=True)
class CommitSession:
    repo_id: str
    week_start: str
    commit: dict
    changes: tuple[dict, ...]


def discover_repos(root: Path) -> list[str]:
    found: set[str] = set()
    for dataset in DATASETS:
        base = root / dataset
        if not base.is_dir():
            continue
        for repo_dir in base.glob("repo=*"):
            if repo_dir.is_dir():
                found.add(repo_dir.name.split("=", 1)[1])
    return sorted(found)


def discover_weeks(root: Path, repo_id: str) -> list[str]:
    weeks: set[str] = set()
    for dataset in DATASETS:
        base = root / dataset / f"repo={repo_id}"
        if not base.is_dir():
            continue
        for year_dir in base.glob("year=*"):
            for week_dir in year_dir.glob("week_start=*"):
                if week_dir.is_dir():
                    weeks.add(week_dir.name.split("=", 1)[1])
    return sorted(weeks, key=date.fromisoformat)


def _partition_path(root: Path, dataset: str, repo_id: str, week_start: str) -> Path:
    return (
        root
        / dataset
        / f"repo={repo_id}"
        / f"year={week_start[:4]}"
        / f"week_start={week_start}"
    )


def _read_rows(path: Path, columns: Sequence[str]) -> list[dict]:
    if not path.is_dir() or not any(path.glob("*.parquet")):
        return []
    dataset = ds.dataset(path.as_posix(), format="parquet")
    available = [name for name in columns if name in dataset.schema.names]
    table = dataset.to_table(columns=available)
    return table.to_pylist()


def iter_sessions(
    root: Path,
    repo_ids: Iterable[str] | None = None,
    stats: FeedStats | None = None,
) -> Iterator[CommitSession]:
    """Sinh session theo repo/tuần, commit trước các file-change của nó."""

    stats = stats if stats is not None else FeedStats()
    repos = sorted(set(repo_ids)) if repo_ids is not None else discover_repos(root)
    for repo_id in repos:
        stats.repos += 1
        weeks = discover_weeks(root, repo_id)
        if not weeks:
            raise FeedError(f"Không tìm thấy partition tuần cho repo {repo_id} trong {root}")
        for week_start in weeks:
            stats.weeks += 1
            commit_rows = _read_rows(
                _partition_path(root, "commits", repo_id, week_start),
                COMMIT_PHYSICAL_COLUMNS,
            )
            change_rows = _read_rows(
                _partition_path(root, "file_changes", repo_id, week_start),
                FILE_CHANGE_PHYSICAL_COLUMNS,
            )

            commits: dict[tuple[str, str], dict] = {}
            for row in commit_rows:
                if not row.get("repo"):
                    row["repo"] = repo_id
                if not row.get("week_start"):
                    row["week_start"] = week_start
                commit = commit_to_contract(row)
                key = (commit["repo_id"], commit["commit_hash"])
                if key in commits:
                    raise FeedError(f"commit trùng khóa {key} trong {repo_id}/{week_start}")
                commits[key] = commit

            by_commit: dict[tuple[str, str], list[dict]] = {}
            for row in change_rows:
                if not row.get("repo"):
                    row["repo"] = repo_id
                if not row.get("week_start"):
                    row["week_start"] = week_start
                change = file_change_to_contract(row)
                key = (change["repo_id"], change["commit_hash"])
                by_commit.setdefault(key, []).append(change)

            for key in by_commit:
                if key not in commits:
                    raise FeedError(
                        f"file_change không có commit metadata: repo={key[0]} "
                        f"commit={key[1]} tuần {week_start}"
                    )

            for key, changes in by_commit.items():
                keys = [(item["commit_hash"], item["file_path"]) for item in changes]
                if len(keys) != len(set(keys)):
                    raise FeedError(
                        f"file_change trùng (commit_hash, file_path) trong {key[0]}/{week_start}"
                    )

            ordered = sorted(
                commits.items(),
                key=lambda item: (
                    to_utc_datetime(item[1].get("committed_at"), "committed_at"),
                    item[0][1],
                ),
            )
            for key, commit in ordered:
                changes = by_commit.get(key)
                if not changes:
                    stats.skipped_commits += 1
                    continue
                stats.commits += 1
                stats.file_changes += len(changes)
                yield CommitSession(
                    repo_id=key[0],
                    week_start=week_start,
                    commit=commit,
                    changes=tuple(sorted(changes, key=lambda item: item["file_path"])),
                )