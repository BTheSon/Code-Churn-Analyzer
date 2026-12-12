"""Đọc và kiểm tra registry Parquet → ClickHouse.

Registry là nguồn ánh xạ cột/khóa/mode. Module này chỉ kiểm tra tính nhất quán
với schema canonical của sink (CH-01); không chứa công thức metric.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Mapping

import yaml

from storage.clickhouse.sink import MODES, table_spec

from .errors import SyncConfigError

DEFAULT_REGISTRY_PATH = Path(__file__).resolve().parent / "registry.yaml"
SUPPORTED_VERSIONS = (1,)

BASE_TYPES = {
    "String",
    "UInt32",
    "UInt64",
    "Int64",
    "Float64",
    "Bool",
    "Date",
    "TimestampUTC",
}

# Kiểu registry chấp nhận cho từng kind của sink.
KIND_TYPES: dict[str, tuple[str, ...]] = {
    "string": ("String",),
    "uint": ("UInt32", "UInt64"),
    "int": ("Int64",),
    "float": ("Float64",),
    "bool": ("Bool",),
    "date": ("Date",),
    "week": ("Date",),
    "datetime": ("TimestampUTC",),
    "datetime64": ("TimestampUTC",),
}

_NULLABLE_RE = re.compile(r"^Nullable\((.+)\)$", re.IGNORECASE)


def parse_type(raw: Any, where: str) -> tuple[str, bool]:
    """Tách `"Nullable(UInt64)"` thành (base, nullable)."""

    if not isinstance(raw, str) or not raw.strip():
        raise SyncConfigError(f"{where}: thiếu \"type\"")
    text = raw.strip()
    match = _NULLABLE_RE.match(text)
    nullable = bool(match)
    base = match.group(1).strip() if match else text
    if base not in BASE_TYPES:
        raise SyncConfigError(
            f"{where}: kiểu {raw!r} không hỗ trợ; dùng một trong {sorted(BASE_TYPES)}"
        )
    return base, nullable


@dataclass(frozen=True)
class ColumnMapping:
    """Một cột đích và cột nguồn tương ứng."""

    name: str
    type_name: str
    required: bool
    nullable: bool
    source: str | None = None
    default: Any = None

    @property
    def source_name(self) -> str:
        return self.source or self.name


@dataclass(frozen=True)
class TableMapping:
    """Ánh xạ một logical table → bảng ClickHouse canonical."""

    logical_table: str
    target: str
    path: str
    key: tuple[str, ...]
    modes: tuple[str, ...]
    default_mode: str
    date_column: str
    columns: tuple[ColumnMapping, ...]

    def column(self, name: str) -> ColumnMapping:
        for column in self.columns:
            if column.name == name:
                return column
        raise KeyError(name)

    @property
    def source_columns(self) -> tuple[str, ...]:
        seen: list[str] = []
        for column in self.columns:
            name = column.source_name
            if name not in seen:
                seen.append(name)
        return tuple(seen)


@dataclass(frozen=True)
class Registry:
    """Nội dung registry đã validate."""

    version: int
    datasets: Mapping[str, tuple[str, ...]]
    tables: Mapping[str, TableMapping]
    path: Path

    def resolve_dataset(self, name: str) -> tuple[TableMapping, ...]:
        if name in self.datasets:
            return tuple(self.tables[table] for table in self.datasets[name])
        if name in self.tables:
            return (self.tables[name],)
        known = sorted({*self.datasets, *self.tables})
        raise SyncConfigError(f"Dataset {name!r} không có trong registry; có: {known}")


def load_registry(path: Path | None = None) -> Registry:
    """Đọc registry YAML; lỗi cấu hình → SyncConfigError (exit 2)."""

    registry_path = Path(path) if path else DEFAULT_REGISTRY_PATH
    if not registry_path.exists():
        raise SyncConfigError(f"Không tìm thấy registry: {registry_path}")
    try:
        raw = yaml.safe_load(registry_path.read_text(encoding="utf-8"))
    except yaml.YAMLError as exc:
        raise SyncConfigError(f"Registry YAML không hợp lệ: {exc}") from exc
    if not isinstance(raw, Mapping):
        raise SyncConfigError("Registry phải là mapping YAML")

    version = raw.get("version")
    if version not in SUPPORTED_VERSIONS:
        raise SyncConfigError(
            f"Registry version {version!r} không hỗ trợ; chấp nhận {SUPPORTED_VERSIONS}"
        )

    tables_raw = raw.get("tables")
    if not isinstance(tables_raw, Mapping) or not tables_raw:
        raise SyncConfigError("Registry thiếu mục \"tables\"")

    tables = {
        str(name): _load_table(str(name), spec)
        for name, spec in tables_raw.items()
    }

    datasets_raw = raw.get("datasets") or {}
    if not isinstance(datasets_raw, Mapping):
        raise SyncConfigError("Registry \"datasets\" phải là mapping")
    datasets: dict[str, tuple[str, ...]] = {}
    for name, members in datasets_raw.items():
        if not isinstance(members, list) or not members:
            raise SyncConfigError(f"Dataset {name!r} phải là danh sách không rỗng")
        for member in members:
            if member not in tables:
                raise SyncConfigError(f"Dataset {name!r} tham chiếu bảng lạ: {member!r}")
        datasets[str(name)] = tuple(str(member) for member in members)

    return Registry(version=int(version), datasets=datasets, tables=tables, path=registry_path)


def _load_table(name: str, raw: Any) -> TableMapping:
    if not isinstance(raw, Mapping):
        raise SyncConfigError(f"Bảng {name!r} phải là mapping")

    target = str(raw.get("target") or name)
    try:
        spec = table_spec(target)
    except Exception as exc:  # UnknownTableError của sink
        raise SyncConfigError(f"Bảng {name!r}: target {target!r} không thuộc schema canonical") from exc

    path = raw.get("path")
    if not isinstance(path, str) or not path.strip():
        raise SyncConfigError(f"Bảng {name!r}: thiếu \"path\"")

    key = tuple(str(item) for item in raw.get("key") or ())
    if key != spec.key:
        raise SyncConfigError(
            f"Bảng {name!r}: key {key} khác schema canonical {spec.key}"
        )

    modes_raw = raw.get("modes") or ()
    modes = tuple(str(item) for item in modes_raw)
    if not modes:
        raise SyncConfigError(f"Bảng {name!r}: thiếu \"modes\"")
    unknown = [mode for mode in modes if mode not in MODES]
    if unknown:
        raise SyncConfigError(f"Bảng {name!r}: mode lạ {unknown}; chấp nhận {MODES}")

    default_mode = str(raw.get("default_mode") or modes[0])
    if default_mode not in modes:
        raise SyncConfigError(f"Bảng {name!r}: default_mode {default_mode!r} không nằm trong modes")

    date_column = raw.get("date_column")
    if date_column not in spec.column_names:
        raise SyncConfigError(f"Bảng {name!r}: date_column {date_column!r} không thuộc bảng đích")
    if spec.column(date_column).kind not in ("date", "week", "datetime", "datetime64"):
        raise SyncConfigError(f"Bảng {name!r}: date_column {date_column!r} không phải cột thời gian")

    columns_raw = raw.get("columns")
    if not isinstance(columns_raw, Mapping) or not columns_raw:
        raise SyncConfigError(f"Bảng {name!r}: thiếu \"columns\"")

    columns: list[ColumnMapping] = []
    for column_name, column_raw in columns_raw.items():
        columns.append(_load_column(name, spec, str(column_name), column_raw))

    by_name = {column.name: column for column in columns}
    for required_column in spec.columns:
        if required_column.required and not required_column.nullable:
            mapping = by_name.get(required_column.name)
            if mapping is None:
                raise SyncConfigError(
                    f"Bảng {name!r}: thiếu cột bắt buộc {required_column.name!r} của schema canonical"
                )
            if not mapping.required and mapping.default is None:
                raise SyncConfigError(
                    f"Bảng {name!r}: cột {required_column.name!r} bắt buộc nhưng registry khai optional không default"
                )
    for key_column in key:
        if key_column not in by_name or not by_name[key_column].required:
            raise SyncConfigError(f"Bảng {name!r}: cột khóa {key_column!r} phải có và required")

    return TableMapping(
        logical_table=name,
        target=target,
        path=path,
        key=key,
        modes=modes,
        default_mode=default_mode,
        date_column=str(date_column),
        columns=tuple(columns),
    )


def _load_column(
    table: str, spec: Any, name: str, raw: Any
) -> ColumnMapping:
    where = f"Bảng {table!r} cột {name!r}"
    if not isinstance(raw, Mapping):
        raise SyncConfigError(f"{where}: phải là mapping")
    if name not in spec.column_names:
        raise SyncConfigError(f"{where}: không thuộc schema canonical {spec.name}")

    base, nullable = parse_type(raw.get("type"), where)
    target_column = spec.column(name)
    if base not in KIND_TYPES.get(target_column.kind, ()):
        raise SyncConfigError(
            f"{where}: kiểu {base} không khớp kind {target_column.kind!r} của schema canonical"
        )
    if nullable != target_column.nullable:
        raise SyncConfigError(
            f"{where}: nullable={nullable} khác schema canonical ({target_column.nullable})"
        )

    source = raw.get("source")
    if source is not None and (not isinstance(source, str) or not source.strip()):
        raise SyncConfigError(f"{where}: \"source\" phải là chuỗi không rỗng")

    required = bool(raw.get("required", True))
    default = raw.get("default")
    return ColumnMapping(
        name=name,
        type_name=str(raw.get("type")),
        required=required,
        nullable=nullable,
        source=str(source) if source else None,
        default=default,
    )
