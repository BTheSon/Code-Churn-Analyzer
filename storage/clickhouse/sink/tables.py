"""Đặc tả bảng đích và bảng staging theo clickhouse-schema-contract.md.

Sink chỉ biết schema logic; không chứa công thức metric hay business rule.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class ColumnSpec:
    """Một cột logic của bảng đích."""

    name: str
    kind: str = "string"
    required: bool = True
    nullable: bool = False
    default: object = None
    min_value: float | None = None
    max_value: float | None = None
    allow_empty: bool = True

    @property
    def optional(self) -> bool:
        return not self.required


@dataclass(frozen=True)
class TableSpec:
    """Bảng phân tích: khóa logic, cột thời gian partition, staging."""

    name: str
    columns: tuple[ColumnSpec, ...]
    key: tuple[str, ...]
    date_column: str
    appendable: bool = False
    replaceable: bool = True

    @property
    def staging(self) -> str:
        return f"{self.name}_staging"

    @property
    def column_names(self) -> tuple[str, ...]:
        return tuple(col.name for col in self.columns)

    def column(self, name: str) -> ColumnSpec:
        for col in self.columns:
            if col.name == name:
                return col
        raise KeyError(name)


FILE_CHANGES = TableSpec(
    name="file_changes",
    columns=(
        ColumnSpec("repo", "string", allow_empty=False),
        ColumnSpec("commit_hash", "string", allow_empty=False),
        ColumnSpec("file_path", "string", allow_empty=False),
        ColumnSpec("committed_at", "datetime"),
        ColumnSpec("author_name", "string"),
        ColumnSpec("author_email", "string"),
        ColumnSpec("added_lines", "uint"),
        ColumnSpec("deleted_lines", "uint"),
        ColumnSpec("loc_after", "int", required=False, nullable=True),
        ColumnSpec("is_bugfix", "bool", required=False, nullable=True),
        ColumnSpec("churn_type", "string", required=False, default=""),
        ColumnSpec("schema_version", "uint"),
        ColumnSpec("updated_at", "datetime64"),
    ),
    key=("repo", "commit_hash", "file_path"),
    date_column="committed_at",
    appendable=True,
)

FILE_WEEK_METRICS = TableSpec(
    name="file_week_metrics",
    columns=(
        ColumnSpec("repo", "string", allow_empty=False),
        ColumnSpec("week_start", "week"),
        ColumnSpec("file_path", "string", allow_empty=False),
        ColumnSpec("churn_abs", "float"),
        ColumnSpec("churn_rel", "float", required=False, nullable=True),
        ColumnSpec("delete_ratio", "float", required=False, nullable=True),
        ColumnSpec("churn_count", "uint"),
        ColumnSpec("n_authors", "uint"),
        ColumnSpec("entropy_contrib", "float", required=False, nullable=True),
        ColumnSpec("updated_at", "datetime64"),
    ),
    key=("repo", "week_start", "file_path"),
    date_column="week_start",
)

FILE_WEEK_RISK = TableSpec(
    name="file_week_risk",
    columns=(
        ColumnSpec("repo", "string", allow_empty=False),
        ColumnSpec("week_start", "week"),
        ColumnSpec("file_path", "string", allow_empty=False),
        ColumnSpec("risk_score", "float", min_value=0.0, max_value=1.0),
        ColumnSpec("model_version", "string", allow_empty=False),
        ColumnSpec("updated_at", "datetime64"),
    ),
    key=("repo", "week_start", "file_path"),
    date_column="week_start",
)

REPO_WEEK_ENTROPY = TableSpec(
    name="repo_week_entropy",
    columns=(
        ColumnSpec("repo", "string", allow_empty=False),
        ColumnSpec("week_start", "week"),
        ColumnSpec("n_files", "uint"),
        ColumnSpec("total_churn", "float"),
        ColumnSpec("entropy_raw", "float", required=False, nullable=True),
        ColumnSpec("entropy_norm", "float", required=False, nullable=True),
        ColumnSpec("updated_at", "datetime64"),
    ),
    key=("repo", "week_start"),
    date_column="week_start",
)

DAILY_ACTIVITY = TableSpec(
    name="daily_activity",
    columns=(
        ColumnSpec("repo", "string", allow_empty=False),
        ColumnSpec("day", "date"),
        ColumnSpec("author_email", "string", allow_empty=False),
        ColumnSpec("author_name", "string"),
        ColumnSpec("commits", "string"),
        ColumnSpec("added", "uint"),
        ColumnSpec("deleted", "uint"),
    ),
    key=("repo", "day", "author_email"),
    date_column="day",
    appendable=False,
    replaceable=False,
)

TABLES: dict[str, TableSpec] = {
    spec.name: spec
    for spec in (
        FILE_CHANGES,
        FILE_WEEK_METRICS,
        FILE_WEEK_RISK,
        REPO_WEEK_ENTROPY,
        DAILY_ACTIVITY,
    )
}

# Bảng tạo staging bằng CREATE TABLE ... AS <target>.
STAGED_TABLES: tuple[TableSpec, ...] = tuple(TABLES.values())

ANALYTICS_TABLES: tuple[str, ...] = (
    "file_changes",
    "file_week_metrics",
    "file_week_risk",
    "repo_week_entropy",
    "daily_activity",
)

LEDGER_TABLE = "_sync_ledger"

SOURCES = ("spark_stream", "parquet_sync")
MODES = ("append_new", "upsert_partition", "replace_scope")
LEDGER_STATUSES = ("received", "staging", "committed", "failed")


def table_spec(name: str) -> TableSpec:
    """Trả về spec; lỗi rõ nếu tên bảng không thuộc schema canonical."""

    from .errors import UnknownTableError

    try:
        return TABLES[name]
    except KeyError as exc:
        raise UnknownTableError(f"Bảng không thuộc schema canonical: {name}") from exc