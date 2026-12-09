"""Lỗi nghiệp vụ của ClickHouse sink (CH-01).

Mỗi lỗi mang mã ổn định trong thuộc tính ``code`` để caller/SYNC-01 ánh xạ
sang exit code.
"""

from __future__ import annotations


class SinkError(Exception):
    """Lỗi gốc; mọi lỗi con giữ một mã ổn định."""

    code = "SINK_ERROR"

    def __init__(self, message: str) -> None:
        super().__init__(message)
        self.message = message

    def __str__(self) -> str:  # pragma: no cover - hiển thị
        return f"[{self.code}] {self.message}"


class ClickHouseError(SinkError):
    """ClickHouse trả lỗi hoặc không kết nối được."""

    code = "CLICKHOUSE_ERROR"


class SchemaError(SinkError):
    """Thiếu bảng hoặc bảng sai cấu trúc."""

    code = "SCHEMA_ERROR"


class ValidationError(SinkError):
    """Dữ liệu đầu vào không hợp lệ."""

    code = "VALIDATION_ERROR"


class UnknownTableError(ValidationError):
    code = "UNKNOWN_TABLE"


class ModeNotAllowedError(ValidationError):
    code = "MODE_NOT_ALLOWED"


class LedgerConflictError(SinkError):
    """Cùng batch_id nhưng checksum khác."""

    code = "LEDGER_CONFLICT"


class WriterBusyError(SinkError):
    """Đã có batch khác đang ghi trên cùng scope."""

    code = "WRITER_BUSY"


class StaleSourceError(SinkError):
    """source_version cũ hơn bản đã commit."""

    code = "STALE_SOURCE"