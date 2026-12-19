"""foreachBatch handler: validate -> quarantine -> ghi ClickHouse qua sink."""

from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Callable

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from storage.clickhouse.sink import ClickHouseSink

from .config import StreamingConfig
from .parse import parse_kafka_batch
from .quarantine import write_quarantine

LOGGER = logging.getLogger(__name__)

SinkFactory = Callable[[], ClickHouseSink]


def apply_batch(
    batch_df: DataFrame,
    batch_id: int,
    *,
    config: StreamingConfig,
    sink_factory: SinkFactory,
    logger: logging.Logger | None = None,
) -> None:
    """Xử lý một micro-batch.

    Lỗi sink được để Spark retry batch (checkpoint chỉ tiến khi hàm trả về).
    """

    log = logger or LOGGER
    parsed = parse_kafka_batch(batch_df)
    write_quarantine(parsed.invalid, config.quarantine_root, batch_id)

    commit_count = parsed.commits.count()
    if commit_count:
        log.info(
            "batch=%s nhận %s commit event; bỏ qua do nhãn is_bugfix xử lý tách biệt ở ML-01 (DEC-24)",
            batch_id,
            commit_count,
        )

    files = parsed.file_changes
    if not files.take(1):
        log.info("batch=%s không có file_change hợp lệ", batch_id)
        return

    # committed_at là chuỗi ISO-8601 UTC: lấy YYYYMM trực tiếp, không qua timezone.
    months = sorted(
        row["month"]
        for row in files.select(
            F.regexp_replace(F.substring(F.col("committed_at"), 1, 7), "-", "").alias(
                "month"
            )
        )
        .distinct()
        .collect()
    )
    sink = sink_factory()
    handle = sink.begin_batch(
        batch_id=f"spark:{config.query_name}:{batch_id}",
        source="spark_stream",
        source_version=datetime.now(timezone.utc),
        scope={"months": months},
        mode="append_new",
    )
    if handle.skipped:
        log.info("batch=%s đã commit ở lần chạy trước, bỏ qua", batch_id)
        return

    result = sink.load_file_changes(handle, files)
    sink.commit_batch(handle)
    log.info(
        "batch=%s ghi file_changes rows=%s months=%s", batch_id, result.rows_written, months
    )