"""Runner MET-01: tính file_week_metrics và repo_week_entropy rồi ghi ClickHouse.

Tái sử dụng phép biến đổi thuần trong `processing.metrics` và `processing.entropy`,
ghi qua `storage.clickhouse.sink` (mode `replace_scope`).

Quy ước đã chốt:
- `DEC-22`: `delete_ratio = sum(deleted_lines) / churn_abs` (`NULL` khi `churn_abs = 0`).
- `DEC-23`: recompute scoped theo `(repo, week_start)` qua `replace_scope`.
"""

from __future__ import annotations

from .runner import MetricsJobConfig, MetricsRunResult, run_metrics_job

__all__ = [
    "MetricsJobConfig",
    "MetricsRunResult",
    "run_metrics_job",
]
