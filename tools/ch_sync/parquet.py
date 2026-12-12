"""Đọc Parquet theo layout Hive và ánh xạ sang cột đích.

Layout dữ liệu hiện có (ING-02 / processing):

    data/cleaned/file_changes/repo=<repo>/year=YYYY/week_start=YYYY-MM-DD/*.parquet
    data/metrics/file_week/repo=<repo>/week_start=YYYY-MM-DD/*.parquet
    data/metrics/repo_week_entropy/repo=<repo>/*.parquet

`repo` và `week_start` vì vậy thường chỉ có trong đường dẫn; module này đọc
partition và gắn lại vào từng hàng trước khi map registry.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Iterable, Mapping

import pyarrow.parquet as pq

from .errors import SyncDataError
from .filters import Filters
from .registry import TableMapping


@dataclass(frozen=True)
class SourceFile:
    """Một file Parquet nguồn và partition Hive của nó."""

    path: Path
    rel_path: str
    partitions: Mapping[str, str]
    num_rows: int


@dataclass(frozen=True)
class MonthPlan:
    """Phần dữ liệu của một bảng đổ vào một tháng partition."""

    month: str
    files: tuple[SourceFile, ...]
    rows: int
    weeks: tuple[tuple[str, date], ...]


@dataclass(frozen=True)
class TablePlan:
    """Kế hoạch sync một bảng: checksum, số dòng, phân bổ theo tháng."""

    mapping: TableMapping
    mode: str
    path: Path
    checksum: str
    filters: Filters
    months: Mapping[str, MonthPlan]
    warnings: tuple[str, ...] = ()

    @property
    def total_rows(self) -> int:
        return sum(month.rows for month in self.months.values())

    @property
    def months_sorted(self) -> tuple[str, ...]:
        return tuple(sorted(self.months))


# ---------------------------------------------------------------------------
# Khám phá file / checksum
# ---------------------------------------------------------------------------
def _iter_parquet_files(root: Path) -> list[Path]:
    files = []
    for path in root.rglob("*.parquet"):
        parts = path.relative_to(root).parts
        if any(part.startswith("_") or part.startswith(".") for part in parts):
            continue
        files.append(path)
    return sorted(files)


def dataset_checksum(root: Path, files: Iterable[Path] | None = None) -> str:
    """Checksum inventory: sha256 của (đường dẫn POSIX tương đối, kích thước).

    Không đọc nội dung Parquet để giữ chi phí thấp trên dataset nhiều file.
    Cùng một cây file (tên + kích thước) cho cùng checksum.
    """

    candidates = files if files is not None else _iter_parquet_files(root)
    items = sorted(
        (path.relative_to(root).as_posix(), path.stat().st_size) for path in candidates
    )
    digest = hashlib.sha256()
    for rel_path, size in items:
        digest.update(f"{rel_path}\t{size}\n".encode("utf-8"))
    return "sha256:" + digest.hexdigest()


def _split_partitions(rel_path: Path) -> dict[str, str]:
    partitions: dict[str, str] = {}
    for part in rel_path.parts[:-1]:
        if "=" in part:
            key, value = part.split("=", 1)
            if key and value:
                partitions[key] = value
    return partitions


def _parse_date(value: Any, where: str) -> date:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    try:
        return date.fromisoformat(str(value).strip()[:10])
    except ValueError as exc:
        raise SyncDataError(f"{where}: giá trị ngày không hợp lệ: {value!r}") from exc


def monday(day: date) -> date:
    return day - timedelta(days=day.weekday())


def _is_monday(day: date) -> bool:
    return day.weekday() == 0


# ---------------------------------------------------------------------------
# Lập kế hoạch
# ---------------------------------------------------------------------------
def build_table_plan(
    mapping: TableMapping,
    path: Path,
    mode: str,
    filters: Filters,
) -> TablePlan:
    """Quét schema + cột ngày để lập kế hoạch, không ghi ClickHouse."""

    path = Path(path)
    if not path.exists():
        raise SyncDataError(f"Không tìm thấy Parquet: {path}")

    root = path.parent if path.is_file() else path
    files = [path] if path.is_file() else _iter_parquet_files(path)
    if not files:
        raise SyncDataError(f"Không có file Parquet trong {path}")

    checksum = dataset_checksum(root, files)
    warnings: set[str] = set()
    buckets: dict[str, dict[str, Any]] = {}
    date_source = mapping.column(mapping.date_column).source_name
    mapped_sources = set(mapping.source_columns)
    seen_columns = False

    for file_path in files:
        try:
            parquet = pq.ParquetFile(file_path)
        except Exception as exc:
            raise SyncDataError(f"Không đọc được Parquet {file_path}: {exc}") from exc

        schema_names = set(parquet.schema_arrow.names)
        rel = file_path.relative_to(root)
        partitions = _split_partitions(rel)
        num_rows = int(parquet.metadata.num_rows)

        if not seen_columns:
            extra = schema_names - mapped_sources
            if extra:
                warnings.add(
                    "Cột nguồn không map (bỏ qua): " + ", ".join(sorted(extra))
                )
            seen_columns = True

        for column in mapping.columns:
            if not column.required or column.default is not None:
                continue
            source = column.source_name
            if source in schema_names or source in partitions:
                continue
            raise SyncDataError(
                f"{rel.as_posix()}: thiếu cột bắt buộc {source!r} cho {mapping.logical_table}"
            )

        repo_partition = partitions.get("repo")
        if filters.repos and repo_partition and not filters.allows_repo(repo_partition):
            continue

        partition_week = None
        if "week_start" in partitions:
            try:
                partition_week = _parse_date(
                    partitions["week_start"], f"{rel.as_posix()} (week_start)"
                )
            except SyncDataError:
                partition_week = None
            if (
                partition_week
                and filters.week_from
                and partition_week + timedelta(days=6) < filters.week_from
            ):
                continue
            if partition_week and filters.week_to and partition_week > filters.week_to:
                continue

        if date_source in schema_names:
            columns = [date_source]
            need_repo = repo_partition is None and "repo" in schema_names
            if need_repo:
                columns.append("repo")
            try:
                table = pq.read_table(file_path, columns=columns)
            except Exception as exc:
                raise SyncDataError(f"Không đọc được cột {columns} của {file_path}: {exc}") from exc
            date_values = table[date_source].to_pylist()
            repo_values = table["repo"].to_pylist() if need_repo else None
        else:
            raw_date = partitions.get(date_source)
            if raw_date is None:
                raise SyncDataError(
                    f"{rel.as_posix()}: không tìm thấy cột/partition {date_source!r}"
                )
            date_values = None
            repo_values = None
            scalar_date = _parse_date(raw_date, f"{rel.as_posix()} ({date_source})")

        source_file = SourceFile(
            path=file_path,
            rel_path=rel.as_posix(),
            partitions=partitions,
            num_rows=num_rows,
        )

        def record(day: date, repo: str | None) -> None:
            if repo is None:
                raise SyncDataError(f"{rel.as_posix()}: không xác định được repo")
            if not filters.allows_repo(repo):
                return
            week = day if mapping.date_column == "week_start" else monday(day)
            if mapping.date_column == "week_start" and not _is_monday(day):
                raise SyncDataError(
                    f"{rel.as_posix()}: week_start {day.isoformat()} không phải thứ Hai"
                )
            if not filters.allows_week(week):
                return
            month = f"{day.year:04d}{day.month:02d}"
            bucket = buckets.setdefault(
                month, {"files": {}, "rows": 0, "weeks": set()}
            )
            bucket["files"][source_file.path] = source_file
            bucket["rows"] += 1
            bucket["weeks"].add((repo, week))

        if date_values is None:
            for _ in range(num_rows):
                record(scalar_date, repo_partition)
        else:
            for index, value in enumerate(date_values):
                if value is None:
                    raise SyncDataError(
                        f"{rel.as_posix()}: {date_source} NULL ở hàng {index}"
                    )
                day = _parse_date(value, f"{rel.as_posix()} hàng {index}")
                repo = repo_partition or (repo_values[index] if repo_values else None)
                record(day, str(repo) if repo is not None else None)

    months = {
        month: MonthPlan(
            month=month,
            files=tuple(sorted(bucket["files"].values(), key=lambda item: item.rel_path)),
            rows=int(bucket["rows"]),
            weeks=tuple(sorted(bucket["weeks"])),
        )
        for month, bucket in buckets.items()
    }
    return TablePlan(
        mapping=mapping,
        mode=mode,
        path=path,
        checksum=checksum,
        filters=filters,
        months=months,
        warnings=tuple(sorted(warnings)),
    )


# ---------------------------------------------------------------------------
# Đọc dữ liệu một tháng
# ---------------------------------------------------------------------------
def read_month_rows(plan: TablePlan, month: str) -> list[dict[str, Any]]:
    """Đọc và map dữ liệu của đúng một tháng partition."""

    bucket = plan.months.get(month)
    if bucket is None:
        return []

    mapping = plan.mapping
    date_source = mapping.column(mapping.date_column).source_name
    rows: list[dict[str, Any]] = []

    for source_file in bucket.files:
        try:
            schema_names = set(pq.ParquetFile(source_file.path).schema_arrow.names)
        except Exception as exc:
            raise SyncDataError(f"Không đọc được {source_file.path}: {exc}") from exc

        columns = [name for name in mapping.source_columns if name in schema_names]
        try:
            table = pq.read_table(source_file.path, columns=columns)
        except Exception as exc:
            raise SyncDataError(f"Không đọc được {source_file.path}: {exc}") from exc

        for index, raw in enumerate(table.to_pylist()):
            values = dict(raw)
            if "repo" not in values and "repo" in source_file.partitions:
                values["repo"] = source_file.partitions["repo"]
            if "week_start" not in values and "week_start" in source_file.partitions:
                values["week_start"] = source_file.partitions["week_start"]

            repo = values.get("repo")
            if repo is None:
                raise SyncDataError(f"{source_file.rel_path}: hàng {index} thiếu repo")
            if not plan.filters.allows_repo(str(repo)):
                continue

            raw_date = values.get(date_source)
            if raw_date is None:
                raise SyncDataError(
                    f"{source_file.rel_path}: hàng {index} thiếu {date_source}"
                )
            day = _parse_date(raw_date, f"{source_file.rel_path} hàng {index}")
            if f"{day.year:04d}{day.month:02d}" != month:
                continue

            week = day if mapping.date_column == "week_start" else monday(day)
            if not plan.filters.allows_week(week):
                continue

            row: dict[str, Any] = {}
            for column in mapping.columns:
                if column.source_name in values:
                    row[column.name] = values[column.source_name]
                elif column.default is not None:
                    row[column.name] = column.default
            rows.append(row)

    return rows
