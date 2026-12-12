"""tools/ch_sync — tool ẩn Parquet → ClickHouse (SYNC-01).

Chỉ map + load theo registry, gọi `storage.clickhouse.sink`; không tính metric,
không import `processing`/`ingestion`/`api`.

Ví dụ:

    python -m tools.ch_sync --dataset metrics --repo sqlite_sqlite \
        --from-week 2026-01-05 --to-week 2026-03-30 \
        --source-version 2026-12-02T23:30:00Z
"""

from __future__ import annotations

from .errors import SyncConfigError, SyncConflictError, SyncDataError, SyncError
from .registry import ColumnMapping, Registry, TableMapping, load_registry
from .runner import SyncReport, run_rebuild_daily, run_sync

__all__ = [
    "ColumnMapping",
    "Registry",
    "SyncConfigError",
    "SyncConflictError",
    "SyncDataError",
    "SyncError",
    "SyncReport",
    "TableMapping",
    "load_registry",
    "run_rebuild_daily",
    "run_sync",
]
