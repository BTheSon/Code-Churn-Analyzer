"""Integration test: so sánh metrics Spark với tính lại bằng pandas/pyarrow.

Test tự bỏ qua khi chưa có dữ liệu cleaned/metrics (ví dụ CI sạch).
"""

from pathlib import Path

import pytest

from processing.spark import PROJECT_ROOT
from processing.verify_metrics import verify

CLEANED_ROOT = PROJECT_ROOT / "data" / "cleaned" / "file_changes"
METRICS_ROOT = PROJECT_ROOT / "data" / "metrics"


@pytest.mark.skipif(
    not (CLEANED_ROOT / "repo=sqlite_sqlite").is_dir(),
    reason="Chưa có cleaned/file_changes cho sqlite_sqlite",
)
@pytest.mark.skipif(
    not (METRICS_ROOT / "file_week").is_dir(),
    reason="Chưa có metrics/file_week",
)
def test_sqlite_metrics_match_independent_python() -> None:
    result = verify("sqlite_sqlite", CLEANED_ROOT, METRICS_ROOT)
    assert result["file_week"]["passed"], result["file_week"]
    assert result["entropy"]["passed"], result["entropy"]
    assert result["passed"] is True
