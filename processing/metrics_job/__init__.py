"""Runner MET-01: tính file_week_metrics và repo_week_entropy rồi ghi ClickHouse.

Tái sử dụng phép biến đổi thuần trong `processing.metrics` và `processing.entropy`,
ghi qua `storage.clickhouse.sink` (mode `replace_scope`).

Phần còn mở (AWAITING_USER_DECISION):
- GAP-10: công thức `delete_ratio` (hiện để NULL).
- GAP-18: chính sách watermark / finalize tuần cho MET-01.
"""

from __future__ import annotations

from .runner import MetricsJobConfig, MetricsRunResult, run_metrics_job

__all__ = [
    "MetricsJobConfig",
    "MetricsRunResult",
    "run_metrics_job",
]
