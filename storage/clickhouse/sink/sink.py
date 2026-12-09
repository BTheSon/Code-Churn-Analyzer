"""ClickHouse sink idempotent dùng chung (CH-01).

Ba mode theo clickhouse-sink-contract.md:
- append_new: anti-join khóa logic rồi insert; MV daily_activity tự chạy.
- upsert_partition: dựng lại partition tháng từ target FINAL + batch; rebuild daily.
- replace_scope: thay đúng scope trong partition tháng; rebuild daily nếu là file_changes.

Sink không chứa công thức metric; không import processing/ingestion/api.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any, Mapping, Sequence

from .client import ClickHouseClient
from .errors import (
    LedgerConflictError,
    ModeNotAllowedError,
    StaleSourceError,
    ValidationError,
    WriterBusyError,
)
from .ledger import (
    fetch_batch,
    fetch_busy_writer,
    fetch_latest_committed_version,
    utcnow,
    write_ledger,
)
from .schema import ensure_schema
from .tables import FILE_CHANGES, MODES, SOURCES, TableSpec, table_spec
from .values import (
    month_key,
    normalize_rows,
    normalize_scope,
    parse_datetime,
    scope_exclusion_sql,
    scope_hash,
    scope_months,
    sql_str,
)


@dataclass
class BatchHandle:
    """Trạng thái một batch logic; caller truyền lại cho các bước sau."""

    batch_id: str
    source: str
    target_table: str
    mode: str
    scope: dict[str, Any]
    scope_hash: str
    checksum: str
    source_version: datetime
    started_at: datetime
    skipped: bool = False
    rows_in: int = 0
    rows_written: int = 0


@dataclass(frozen=True)
class LoadResult:
    table: str
    mode: str
    rows_in: int
    rows_written: int
    months: tuple[str, ...] = ()
    rebuilt_months: tuple[str, ...] = ()


class ClickHouseSink:
    """Bọc ClickHouseClient, bảo đảm idempotency theo batch/scope."""

    def __init__(self, client: ClickHouseClient, init_sql_path: Any = None) -> None:
        self._client = client
        self._init_sql_path = init_sql_path
        self._schema_ready = False

    # -- schema -------------------------------------------------------------
    def ensure_schema(self) -> None:
        if self._schema_ready:
            return
        ensure_schema(self._client, self._init_sql_path)
        self._schema_ready = True

    # -- vòng đời batch -----------------------------------------------------
    def begin_batch(
        self,
        batch_id: str,
        source: str,
        source_version: Any,
        scope: Mapping[str, Any],
        mode: str,
        target_table: str = "file_changes",
        checksum: str = "",
        force: bool = False,
    ) -> BatchHandle:
        if not batch_id:
            raise ValidationError("batch_id bắt buộc")
        if source not in SOURCES:
            raise ValidationError(f"source phải thuộc {SOURCES}, nhận {source!r}")
        if mode not in MODES:
            raise ValidationError(f"mode phải thuộc {MODES}, nhận {mode!r}")

        spec = table_spec(target_table)
        self._assert_mode_allowed(spec, mode)
        self.ensure_schema()

        normalized_scope = normalize_scope(spec, scope)
        digest = scope_hash(normalized_scope)
        version = parse_datetime(source_version) if source_version else utcnow()
        started_at = utcnow()

        existing = fetch_batch(self._client, batch_id, target_table)
        if existing and existing.get("status") == "committed":
            existing_checksum = str(existing.get("checksum") or "")
            if checksum and existing_checksum and checksum != existing_checksum:
                raise LedgerConflictError(
                    f"batch_id {batch_id} đã commit với checksum khác"
                )
            return BatchHandle(
                batch_id=batch_id,
                source=source,
                target_table=target_table,
                mode=mode,
                scope=normalized_scope,
                scope_hash=digest,
                checksum=checksum or existing_checksum,
                source_version=version,
                started_at=started_at,
                skipped=True,
                rows_written=int(existing.get("rows_written") or 0),
            )

        busy = fetch_busy_writer(self._client, digest, batch_id)
        if busy:
            raise WriterBusyError(
                f"Scope {digest[:12]} đang được ghi bởi batch {busy.get('batch_id')}"
            )

        if not force and mode != "append_new":
            latest = fetch_latest_committed_version(self._client, target_table, digest)
            if latest is not None and latest > version:
                raise StaleSourceError(
                    f"source_version {version.isoformat()} cũ hơn bản đã commit "
                    f"{latest.isoformat()} cho scope {digest[:12]}"
                )

        write_ledger(
            self._client,
            batch_id=batch_id,
            source=source,
            target_table=target_table,
            mode=mode,
            scope_hash=digest,
            status="received",
            checksum=checksum,
            source_version=version,
            started_at=started_at,
        )

        return BatchHandle(
            batch_id=batch_id,
            source=source,
            target_table=target_table,
            mode=mode,
            scope=normalized_scope,
            scope_hash=digest,
            checksum=checksum,
            source_version=version,
            started_at=started_at,
        )

    def commit_batch(self, handle: BatchHandle) -> None:
        if handle.skipped:
            return
        write_ledger(
            self._client,
            batch_id=handle.batch_id,
            source=handle.source,
            target_table=handle.target_table,
            mode=handle.mode,
            scope_hash=handle.scope_hash,
            status="committed",
            checksum=handle.checksum,
            source_version=handle.source_version,
            rows_in=handle.rows_in,
            rows_written=handle.rows_written,
            started_at=handle.started_at,
            finished_at=utcnow(),
        )

    def fail_batch(self, handle: BatchHandle, error: Any) -> None:
        if handle.skipped:
            return
        write_ledger(
            self._client,
            batch_id=handle.batch_id,
            source=handle.source,
            target_table=handle.target_table,
            mode=handle.mode,
            scope_hash=handle.scope_hash,
            status="failed",
            checksum=handle.checksum,
            source_version=handle.source_version,
            rows_in=handle.rows_in,
            rows_written=handle.rows_written,
            error=str(error),
            started_at=handle.started_at,
            finished_at=utcnow(),
        )

    # -- nạp dữ liệu --------------------------------------------------------
    def load_file_changes(
        self,
        handle: BatchHandle,
        rows: Any,
        mode: str | None = None,
        rebuild_daily: bool = True,
    ) -> LoadResult:
        if handle.skipped:
            return LoadResult(FILE_CHANGES.name, handle.mode, 0, 0)
        if handle.target_table != FILE_CHANGES.name:
            raise ValidationError(
                f"Handle đang trỏ tới {handle.target_table}, không phải file_changes"
            )

        effective_mode = mode or handle.mode
        self._assert_mode_allowed(FILE_CHANGES, effective_mode)

        try:
            normalized = normalize_rows(FILE_CHANGES, rows)
            handle.rows_in += len(normalized)
            self._set_status(handle, "staging")
            if not normalized:
                return LoadResult(FILE_CHANGES.name, effective_mode, 0, 0)

            if effective_mode == "append_new":
                return self._append_file_changes(handle, normalized)
            if effective_mode == "upsert_partition":
                return self._upsert_file_changes(handle, normalized, rebuild_daily)
            return self._replace_file_changes_scope(handle, normalized, rebuild_daily)
        except Exception as exc:
            self._safe_fail(handle, exc)
            raise

    def replace_table_scope(
        self, handle: BatchHandle, table: str, rows: Any
    ) -> LoadResult:
        if handle.skipped:
            return LoadResult(table, handle.mode, 0, 0)
        spec = table_spec(table)
        if handle.target_table != table:
            raise ValidationError(
                f"Handle đang trỏ tới {handle.target_table}, không phải {table}"
            )
        if handle.mode != "replace_scope":
            raise ModeNotAllowedError("replace_table_scope yêu cầu mode replace_scope")
        if not spec.replaceable:
            raise ModeNotAllowedError(f"Bảng {table} không hỗ trợ replace_scope")

        try:
            normalized = normalize_rows(spec, rows)
            handle.rows_in += len(normalized)
            self._set_status(handle, "staging")
            months = scope_months(spec, handle.scope, normalized)
            if not normalized:
                return LoadResult(table, handle.mode, 0, 0, tuple(months))

            self._truncate(spec.staging)
            self._insert_rows(spec, normalized)
            for month in months:
                condition = scope_exclusion_sql(spec, handle.scope, month)
                if condition is not None:
                    self._insert_existing(spec, month, condition)
                self._replace_partition(spec, month)

            handle.rows_written += len(normalized)
            return LoadResult(
                table,
                handle.mode,
                len(normalized),
                len(normalized),
                tuple(months),
            )
        except Exception as exc:
            self._safe_fail(handle, exc)
            raise

    def rebuild_daily_activity(
        self, handle: BatchHandle, months: Sequence[Any]
    ) -> LoadResult:
        month_list = sorted({month_key(month) for month in months})
        if not month_list:
            return LoadResult("daily_activity", "rebuild", 0, 0)

        staging = "daily_activity_staging"
        self._truncate(staging)
        for month in month_list:
            self._client.command(
                f"INSERT INTO {staging} "
                "(repo, day, author_email, author_name, commits, added, deleted) "
                "SELECT repo, toDate(committed_at) AS day, author_email, "
                "max(author_name) AS author_name, uniqExactState(commit_hash) AS commits, "
                "sum(added_lines) AS added, sum(deleted_lines) AS deleted "
                f"FROM {FILE_CHANGES.name} FINAL "
                f"WHERE toYYYYMM(committed_at) = {int(month)} "
                "GROUP BY repo, day, author_email"
            )
        for month in month_list:
            self._client.command(
                f"ALTER TABLE daily_activity REPLACE PARTITION {int(month)} FROM {staging}"
            )

        return LoadResult(
            "daily_activity",
            "rebuild",
            0,
            0,
            tuple(month_list),
            tuple(month_list),
        )

    # -- mode implementations ----------------------------------------------
    def _append_file_changes(
        self, handle: BatchHandle, rows: Sequence[Mapping[str, Any]]
    ) -> LoadResult:
        spec = FILE_CHANGES
        self._truncate(spec.staging)
        self._insert_rows(spec, rows)

        columns = ", ".join(spec.column_names)
        selected = ", ".join(f"s.{name}" for name in spec.column_names)
        join = " AND ".join(f"s.{name} = f.{name}" for name in spec.key)
        # Đếm trước khi insert: X-ClickHouse-Summary cộng cả hàng MV ghi vào
        # daily_activity nên không dùng trực tiếp written_rows cho file_changes.
        counted = self._client.query(
            f"SELECT count() AS c FROM {spec.staging} AS s "
            f"LEFT ANTI JOIN {spec.name} AS f ON {join}"
        )
        written = int(counted[0]["c"]) if counted else 0
        self._client.command(
            f"INSERT INTO {spec.name} ({columns}) "
            f"SELECT {selected} FROM {spec.staging} AS s "
            f"LEFT ANTI JOIN {spec.name} AS f ON {join}"
        )
        handle.rows_written += written
        return LoadResult(
            spec.name,
            "append_new",
            len(rows),
            written,
        )

    def _upsert_file_changes(
        self,
        handle: BatchHandle,
        rows: Sequence[Mapping[str, Any]],
        rebuild_daily: bool,
    ) -> LoadResult:
        spec = FILE_CHANGES
        months = sorted({month_key(row["committed_at"]) for row in rows})
        self._truncate(spec.staging)
        self._insert_rows(spec, rows)
        for month in months:
            self._insert_existing(spec, month, condition=None)
            self._replace_partition(spec, month)
        if rebuild_daily:
            self.rebuild_daily_activity(handle, months)
        handle.rows_written += len(rows)
        return LoadResult(
            spec.name,
            "upsert_partition",
            len(rows),
            len(rows),
            tuple(months),
            tuple(months) if rebuild_daily else (),
        )

    def _replace_file_changes_scope(
        self,
        handle: BatchHandle,
        rows: Sequence[Mapping[str, Any]],
        rebuild_daily: bool,
    ) -> LoadResult:
        spec = FILE_CHANGES
        months = scope_months(spec, handle.scope, rows)
        self._truncate(spec.staging)
        self._insert_rows(spec, rows)
        for month in months:
            condition = scope_exclusion_sql(spec, handle.scope, month)
            if condition is not None:
                self._insert_existing(spec, month, condition=condition)
            self._replace_partition(spec, month)
        if rebuild_daily:
            self.rebuild_daily_activity(handle, months)
        handle.rows_written += len(rows)
        return LoadResult(
            spec.name,
            "replace_scope",
            len(rows),
            len(rows),
            tuple(months),
            tuple(months) if rebuild_daily else (),
        )

    # -- helpers ------------------------------------------------------------
    def _insert_rows(self, spec: TableSpec, rows: Sequence[Mapping[str, Any]]) -> int:
        return self._client.insert_rows(spec.staging, spec.column_names, rows)

    def _insert_existing(
        self, spec: TableSpec, month: str, condition: str | None
    ) -> None:
        columns = ", ".join(spec.column_names)
        where = f"toYYYYMM({spec.date_column}) = {int(month)}"
        if condition:
            where += f" AND ({condition})"
        self._client.command(
            f"INSERT INTO {spec.staging} ({columns}) "
            f"SELECT {columns} FROM {spec.name} FINAL WHERE {where}"
        )

    def _replace_partition(self, spec: TableSpec, month: str) -> None:
        self._client.command(
            f"ALTER TABLE {spec.name} REPLACE PARTITION {int(month)} FROM {spec.staging}"
        )

    def _truncate(self, table: str) -> None:
        self._client.command(f"TRUNCATE TABLE IF EXISTS {table}")

    def _set_status(self, handle: BatchHandle, status: str) -> None:
        write_ledger(
            self._client,
            batch_id=handle.batch_id,
            source=handle.source,
            target_table=handle.target_table,
            mode=handle.mode,
            scope_hash=handle.scope_hash,
            status=status,
            checksum=handle.checksum,
            source_version=handle.source_version,
            rows_in=handle.rows_in,
            rows_written=handle.rows_written,
            started_at=handle.started_at,
        )

    def _safe_fail(self, handle: BatchHandle, error: Exception) -> None:
        try:
            self.fail_batch(handle, error)
        except Exception:
            # Không che lỗi gốc nếu ledger không ghi được.
            pass

    @staticmethod
    def _assert_mode_allowed(spec: TableSpec, mode: str) -> None:
        if mode == "append_new" and not spec.appendable:
            raise ModeNotAllowedError(f"Bảng {spec.name} không hỗ trợ append_new")
        if mode == "upsert_partition" and spec.name != "file_changes":
            raise ModeNotAllowedError(f"Bảng {spec.name} không hỗ trợ upsert_partition")
        if mode == "replace_scope" and not spec.replaceable:
            raise ModeNotAllowedError(f"Bảng {spec.name} không hỗ trợ replace_scope")


