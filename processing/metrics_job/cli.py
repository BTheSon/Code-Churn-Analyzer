"""CLI: python -m processing.metrics_job."""

from __future__ import annotations

import argparse
import json
import sys
from datetime import date
from pathlib import Path

from processing.spark import configure_console_encoding, create_spark_session
from storage.clickhouse.sink import SinkError

from .runner import MetricsJobConfig, run_metrics_job


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m processing.metrics_job",
        description="MET-01: Tính file_week_metrics và repo_week_entropy rồi ghi ClickHouse.",
    )
    parser.add_argument(
        "--source",
        choices=("clickhouse", "parquet"),
        default="clickhouse",
        help="Nguồn file_changes (mặc định: clickhouse)",
    )
    parser.add_argument("--cleaned-root", type=Path, default=Path("data/cleaned/file_changes"))
    parser.add_argument("--repo", action="append", default=[], help="Lọc repo_id (lặp lại được)")
    parser.add_argument("--start-week", help="Tuần bắt đầu (thứ Hai, YYYY-MM-DD)")
    parser.add_argument("--end-week", help="Tuần kết thúc (thứ Hai, YYYY-MM-DD)")
    parser.add_argument("--salt-buckets", type=int, default=0)
    parser.add_argument("--no-clickhouse", action="store_true", help="Không ghi ClickHouse")
    parser.add_argument("--output-parquet-root", type=Path, help="Thư mục xuất Parquet tùy chọn")
    parser.add_argument("--metadata-path", type=Path, help="File JSON quality metadata")
    parser.add_argument("--source-version", help="Timestamp version cho sink ledger")
    parser.add_argument("--force", action="store_true", help="Cho phép ghi đè source_version cũ")
    parser.add_argument("--driver-memory", default="4g")
    parser.add_argument("--shuffle-partitions", type=int, default=8)
    return parser


def _parse_week(flag: str, raw: str | None) -> date | None:
    if raw is None:
        return None
    try:
        day = date.fromisoformat(raw.strip()[:10])
    except ValueError as exc:
        raise ValueError(f"{flag} không phải ngày hợp lệ: {raw!r}") from exc
    if day.weekday() != 0:
        raise ValueError(f"{flag} phải là thứ Hai, nhận {day.isoformat()}")
    return day


def main(argv: list[str] | None = None) -> int:
    configure_console_encoding()
    args = build_parser().parse_args(argv)
    try:
        config = MetricsJobConfig(
            input_source=args.source,
            cleaned_root=args.cleaned_root,
            repos=tuple(sorted({repo for repo in args.repo if repo})),
            start_week=_parse_week("--start-week", args.start_week),
            end_week=_parse_week("--end-week", args.end_week),
            salt_buckets=args.salt_buckets,
            write_clickhouse=not args.no_clickhouse,
            output_parquet_root=args.output_parquet_root,
            metadata_path=args.metadata_path,
            source_version=args.source_version,
            force=args.force,
        )
    except ValueError as exc:
        print(f"LỖI cấu hình: {exc}", file=sys.stderr)
        return 2

    spark = create_spark_session(
        app_name="met01-churn-entropy",
        driver_memory=args.driver_memory,
        shuffle_partitions=args.shuffle_partitions,
    )
    try:
        result = run_metrics_job(spark, config)
    except (ValueError, FileNotFoundError, SinkError) as exc:
        print(f"LỖI: {exc}", file=sys.stderr)
        return 1
    finally:
        spark.stop()

    print(
        json.dumps(
            {
                "repos": list(result.repos),
                "weeks_count": result.weeks_count,
                "file_week_rows": result.file_week_rows,
                "entropy_rows": result.entropy_rows,
                "skipped_tables": list(result.skipped_tables),
            },
            ensure_ascii=False,
        )
    )
    return 0
