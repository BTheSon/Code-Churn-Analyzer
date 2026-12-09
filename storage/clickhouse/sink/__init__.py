"""ClickHouse sink idempotent dùng chung cho direct writer và tools/ch_sync.

Ví dụ tối thiểu:

    from storage.clickhouse.sink import ClickHouseSink, HttpClickHouseClient

    client = HttpClickHouseClient.from_env()
    sink = ClickHouseSink(client)
    handle = sink.begin_batch(
        batch_id="spark:q1:7",
        source="spark_stream",
        source_version="2026-12-09T00:00:00Z",
        scope={"months": ["202612"]},
        mode="upsert_partition",
    )
    sink.load_file_changes(handle, rows)
    sink.commit_batch(handle)
"""

from __future__ import annotations

from .client import ClickHouseClient, HttpClickHouseClient
from .errors import (
    ClickHouseError,
    LedgerConflictError,
    ModeNotAllowedError,
    SchemaError,
    SinkError,
    StaleSourceError,
    UnknownTableError,
    ValidationError,
    WriterBusyError,
)
from .schema import ensure_schema, load_init_sql
from .sink import BatchHandle, ClickHouseSink, LoadResult
from .tables import (
    ANALYTICS_TABLES,
    LEDGER_TABLE,
    MODES,
    SOURCES,
    TABLES,
    TableSpec,
    table_spec,
)

__all__ = [
    "ANALYTICS_TABLES",
    "BatchHandle",
    "ClickHouseClient",
    "ClickHouseError",
    "ClickHouseSink",
    "HttpClickHouseClient",
    "LEDGER_TABLE",
    "LedgerConflictError",
    "LoadResult",
    "MODES",
    "ModeNotAllowedError",
    "SOURCES",
    "SchemaError",
    "SinkError",
    "StaleSourceError",
    "TABLES",
    "TableSpec",
    "UnknownTableError",
    "ValidationError",
    "WriterBusyError",
    "ensure_schema",
    "load_init_sql",
    "table_spec",
]