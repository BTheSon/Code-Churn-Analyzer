"""Đọc/ghi _sync_ledger và các kiểm tra điều phối writer."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any

from .client import ClickHouseClient
from .errors import ValidationError
from .tables import LEDGER_TABLE
from .values import sql_datetime64, sql_str


LEDGER_COLUMNS = (
    "batch_id",
    "source",
    "target_table",
    "mode",
    "scope_hash",
    "status",
    "rows_in",
    "rows_written",
    "checksum",
    "source_version",
    "error",
    "started_at",
    "finished_at",
    "updated_at",
)


def utcnow() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


_LAST_UPDATED = datetime(1970, 1, 1)


def next_ledger_time() -> datetime:
    """Bảo đảm updated_at tăng đơn điệu trong process.

    ReplacingMergeTree(updated_at) chỉ phân giải theo `updated_at`. Nếu nhiều
    lần ghi ledger rơi vào cùng một mili-giây, thứ tự có thể không xác định.
    Hàm này đẩy thời điểm lên 1ms khi cần; giả định một writer trên mỗi scope.
    """

    global _LAST_UPDATED
    moment = utcnow()
    if moment <= _LAST_UPDATED:
        moment = _LAST_UPDATED + timedelta(milliseconds=1)
    _LAST_UPDATED = moment
    return moment


def fetch_batch(
    client: ClickHouseClient, batch_id: str, target_table: str
) -> dict[str, Any] | None:
    rows = client.query(
        "SELECT batch_id, status, checksum, rows_written, source_version "
        f"FROM {LEDGER_TABLE} FINAL "
        f"WHERE batch_id = {sql_str(batch_id)} AND target_table = {sql_str(target_table)} "
        "LIMIT 1"
    )
    return rows[0] if rows else None


def fetch_busy_writer(
    client: ClickHouseClient, scope_hash: str, batch_id: str
) -> dict[str, Any] | None:
    rows = client.query(
        "SELECT batch_id, status "
        f"FROM {LEDGER_TABLE} FINAL "
        f"WHERE scope_hash = {sql_str(scope_hash)} "
        "AND status IN ('received', 'staging') "
        f"AND batch_id != {sql_str(batch_id)} "
        "LIMIT 1"
    )
    return rows[0] if rows else None


def fetch_latest_committed_version(
    client: ClickHouseClient, target_table: str, scope_hash: str
) -> datetime | None:
    rows = client.query(
        "SELECT max(source_version) AS version "
        f"FROM {LEDGER_TABLE} FINAL "
        f"WHERE target_table = {sql_str(target_table)} "
        f"AND scope_hash = {sql_str(scope_hash)} "
        "AND status = 'committed'"
    )
    if not rows or rows[0].get("version") in (None, ""):
        return None
    value = rows[0]["version"]
    if isinstance(value, datetime):
        return value.replace(tzinfo=None)
    text = str(value).strip().replace("Z", "+00:00")
    parsed = datetime.fromisoformat(text)
    return parsed.astimezone(timezone.utc).replace(tzinfo=None) if parsed.tzinfo else parsed


def write_ledger(
    client: ClickHouseClient,
    *,
    batch_id: str,
    source: str,
    target_table: str,
    mode: str,
    scope_hash: str,
    status: str,
    checksum: str = "",
    source_version: datetime,
    rows_in: int = 0,
    rows_written: int = 0,
    error: str = "",
    started_at: datetime,
    finished_at: datetime | None = None,
) -> None:
    if status not in ("received", "staging", "committed", "failed"):
        raise ValidationError(f"Ledger status không hợp lệ: {status}")
    if len(error) > 4000:
        error = error[:4000]

    values = (
        sql_str(batch_id),
        sql_str(source),
        sql_str(target_table),
        sql_str(mode),
        sql_str(scope_hash),
        sql_str(status),
        str(int(rows_in)),
        str(int(rows_written)),
        sql_str(checksum),
        sql_datetime64(source_version),
        sql_str(error),
        sql_datetime64(started_at),
        "NULL" if finished_at is None else sql_datetime64(finished_at),
        sql_datetime64(next_ledger_time()),
    )
    client.command(
        f"INSERT INTO {LEDGER_TABLE} ({', '.join(LEDGER_COLUMNS)}) VALUES ({', '.join(values)})"
    )
