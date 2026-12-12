"""Đọc và kiểm tra manifest sync theo parquet-sync-contract §3."""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any

from storage.clickhouse.sink import MODES

from .errors import SyncConfigError
from .filters import Filters
from .registry import Registry

SCHEMA_VERSION = 1
SOURCE = "parquet_sync"


@dataclass(frozen=True)
class ManifestTable:
    logical_table: str
    path: Path
    rows: int | None
    checksum: str
    mode: str | None


@dataclass(frozen=True)
class Manifest:
    batch_id: str | None
    source: str
    source_version: str
    schema_version: int
    mode: str | None
    filters: Filters
    tables: tuple[ManifestTable, ...]


def load_manifest(path: Path, root: Path, registry: Registry) -> Manifest:
    """Đọc manifest JSON; lỗi cấu trúc → SyncConfigError (exit 2)."""

    manifest_path = Path(path)
    if not manifest_path.exists():
        raise SyncConfigError(f"Không tìm thấy manifest: {manifest_path}")
    try:
        raw = json.loads(manifest_path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise SyncConfigError(f"Manifest không phải JSON hợp lệ: {exc}") from exc
    if not isinstance(raw, dict):
        raise SyncConfigError("Manifest phải là JSON object")

    source = raw.get("source")
    if source != SOURCE:
        raise SyncConfigError(f"Manifest \"source\" phải là {SOURCE!r}, nhận {source!r}")

    source_version = raw.get("source_version")
    if not isinstance(source_version, str) or not source_version.strip():
        raise SyncConfigError("Manifest thiếu \"source_version\"")

    schema_version = raw.get("schema_version")
    if schema_version != SCHEMA_VERSION:
        raise SyncConfigError(
            f"Manifest schema_version phải là {SCHEMA_VERSION}, nhận {schema_version!r}"
        )

    mode = raw.get("mode")
    if mode is not None and mode not in MODES:
        raise SyncConfigError(f"Manifest mode {mode!r} không thuộc {MODES}")

    batch_id = raw.get("batch_id")
    if batch_id is not None and (not isinstance(batch_id, str) or not batch_id.strip()):
        raise SyncConfigError("Manifest \"batch_id\" phải là chuỗi không rỗng")

    filters = _parse_scope(raw.get("scope"), root)

    tables_raw = raw.get("tables")
    if not isinstance(tables_raw, list) or not tables_raw:
        raise SyncConfigError("Manifest thiếu danh sách \"tables\"")

    tables: list[ManifestTable] = []
    for index, item in enumerate(tables_raw):
        tables.append(_parse_table(index, item, root, registry))

    return Manifest(
        batch_id=str(batch_id) if batch_id else None,
        source=str(source),
        source_version=source_version.strip(),
        schema_version=int(schema_version),
        mode=str(mode) if mode else None,
        filters=filters,
        tables=tuple(tables),
    )


def _parse_scope(raw: Any, root: Path) -> Filters:
    if raw is None:
        return Filters()
    if not isinstance(raw, dict):
        raise SyncConfigError("Manifest \"scope\" phải là object")

    repos_raw = raw.get("repos") or ()
    if not isinstance(repos_raw, list) or not all(isinstance(item, str) for item in repos_raw):
        raise SyncConfigError("scope.repos phải là danh sách chuỗi")
    repos = tuple(sorted({item.strip() for item in repos_raw if item.strip()}))

    week_from = _parse_monday("scope.week_start_from", raw.get("week_start_from"))
    week_to = _parse_monday("scope.week_start_to", raw.get("week_start_to"))
    if week_from and week_to and week_from > week_to:
        raise SyncConfigError(f"scope: week_start_from {week_from} > week_start_to {week_to}")
    return Filters(repos=repos, week_from=week_from, week_to=week_to)


def _parse_table(index: int, raw: Any, root: Path, registry: Registry) -> ManifestTable:
    where = f"tables[{index}]"
    if not isinstance(raw, dict):
        raise SyncConfigError(f"{where} phải là object")

    logical_table = raw.get("logical_table")
    if logical_table not in registry.tables:
        raise SyncConfigError(
            f"{where}.logical_table {logical_table!r} không có trong registry "
            f"{sorted(registry.tables)}"
        )

    fmt = raw.get("format", "parquet")
    if fmt != "parquet":
        raise SyncConfigError(f"{where}.format phải là \"parquet\", nhận {fmt!r}")

    path_raw = raw.get("path")
    if not isinstance(path_raw, str) or not path_raw.strip():
        raise SyncConfigError(f"{where}.path bắt buộc")

    path = Path(path_raw)
    if not path.is_absolute():
        path = Path(root) / path

    rows = raw.get("rows")
    if rows is not None and (not isinstance(rows, int) or isinstance(rows, bool) or rows < 0):
        raise SyncConfigError(f"{where}.rows phải là số nguyên >= 0")

    checksum = raw.get("checksum") or ""
    if not isinstance(checksum, str):
        raise SyncConfigError(f"{where}.checksum phải là chuỗi")

    mode = raw.get("mode")
    if mode is not None and mode not in MODES:
        raise SyncConfigError(f"{where}.mode {mode!r} không thuộc {MODES}")

    return ManifestTable(
        logical_table=str(logical_table),
        path=path,
        rows=rows,
        checksum=checksum.strip(),
        mode=str(mode) if mode else None,
    )


def _parse_monday(where: str, raw: Any) -> date | None:
    if raw is None:
        return None
    if not isinstance(raw, str) or not raw.strip():
        raise SyncConfigError(f"{where} phải là chuỗi ngày YYYY-MM-DD")
    try:
        value = date.fromisoformat(raw.strip()[:10])
    except ValueError as exc:
        raise SyncConfigError(f"{where} không phải ngày hợp lệ: {raw!r}") from exc
    if value.weekday() != 0:
        raise SyncConfigError(f"{where} phải là thứ Hai, nhận {value.isoformat()}")
    return value
