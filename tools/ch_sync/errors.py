"""Lỗi của tools/ch_sync, ánh xạ sang exit code theo parquet-sync-contract §7."""

from __future__ import annotations


class SyncError(Exception):
    """Lỗi gốc; mỗi lỗi con mang exit code ổn định."""

    exit_code = 1

    def __init__(self, message: str) -> None:
        super().__init__(message)
        self.message = message


class SyncConfigError(SyncError):
    """CLI/config/manifest không hợp lệ."""

    exit_code = 2


class SyncDataError(SyncError):
    """Dữ liệu/IO/schema/ClickHouse lỗi trong lúc sync."""

    exit_code = 1


class SyncConflictError(SyncError):
    """STALE_SOURCE, WRITER_BUSY hoặc xung đột ledger."""

    exit_code = 3
