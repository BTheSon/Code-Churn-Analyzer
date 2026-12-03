"""So sánh bố cục ghi Parquet giữa baseline và optimized trên phạm vi nhỏ.

Script chạy hai variant ghi (`baseline_write`, `optimized_write`) trên cùng
một cửa sổ tuần và cùng danh sách repo, rồi xuất thống kê file/partition để
đưa vào báo cáo. Không thay đổi dữ liệu metrics chính thức.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

from processing.benchmark_skew import (
    DEFAULT_CLEANED_ROOT,
    run_once,
)
from processing.spark import PROJECT_ROOT, configure_console_encoding

DEFAULT_BENCHMARK_ROOT = PROJECT_ROOT / "data" / "metrics" / "_benchmark_layout"
DEFAULT_OUTPUT = PROJECT_ROOT / "data" / "reports" / "write_layout_scoped.json"


def _summary(run: dict[str, Any]) -> dict[str, Any]:
    file_week = run["output"]["file_week"]
    return {
        "wall_seconds": run["wall_seconds"],
        "tasks": run["overall"]["tasks"],
        "files": file_week["files"],
        "bytes": file_week["bytes"],
        "rows": file_week["rows"],
        "partitions": file_week["partitions"],
        "rows_per_partition": file_week["rows_per_partition"],
        "file_size_bytes": file_week["file_size_bytes"],
    }


def main() -> None:
    configure_console_encoding()
    parser = argparse.ArgumentParser(
        description="So sánh bố cục ghi Parquet baseline/optimized"
    )
    parser.add_argument(
        "--repo",
        action="append",
        default=[],
        help="Repo cần đo (có thể lặp lại); mặc định sqlite_sqlite",
    )
    parser.add_argument("--start-week", default="2026-01-05")
    parser.add_argument("--end-week", default="2026-11-16")
    parser.add_argument("--driver-memory", default="6g")
    parser.add_argument("--cores", type=int, default=0)
    parser.add_argument(
        "--cleaned-root", type=Path, default=DEFAULT_CLEANED_ROOT
    )
    parser.add_argument(
        "--benchmark-root", type=Path, default=DEFAULT_BENCHMARK_ROOT
    )
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT)
    args = parser.parse_args()

    repos = args.repo or ["sqlite_sqlite"]
    master = "local[*]" if args.cores <= 0 else f"local[{args.cores}]"
    result: dict[str, Any] = {}
    for variant in ("baseline_write", "optimized_write"):
        run = run_once(
            variant,
            0,
            repos,
            args.cleaned_root,
            args.benchmark_root,
            args.driver_memory,
            master,
            start_week=args.start_week,
            end_week=args.end_week,
        )
        result[variant] = _summary(run)
        print(variant, result[variant], flush=True)

    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(
        json.dumps(result, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )
    print(f"Đã ghi {args.output}", flush=True)


if __name__ == "__main__":
    main()
