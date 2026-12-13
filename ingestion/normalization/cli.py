"""CLI chuẩn hóa trước Kafka: ``python -m ingestion.normalization``."""

from __future__ import annotations

import argparse
import sys
from datetime import datetime, timezone
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]

DEFAULT_RULES_PATH = PROJECT_ROOT / "config" / "cleaning_rules.yaml"
DEFAULT_INPUT_ROOT = PROJECT_ROOT / "data" / "parquet"
DEFAULT_OUTPUT_ROOT = PROJECT_ROOT / "data" / "cleaned"
DEFAULT_RAW_ROOT = PROJECT_ROOT / "data" / "raw"
DEFAULT_DELTA_PARQUET_ROOT = PROJECT_ROOT / "data" / "parquet_deltas"
DEFAULT_DELTA_CHECKPOINT_ROOT = PROJECT_ROOT / "data" / "checkpoints_deltas"


def _configure_stdio() -> None:
    for stream in (sys.stdout, sys.stderr):
        reconfigure = getattr(stream, "reconfigure", None)
        if reconfigure is not None:
            try:
                reconfigure(encoding="utf-8", errors="replace")
            except (OSError, ValueError):
                pass


def _parse_reference_time(value: str | None) -> datetime | None:
    if value is None:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ValueError(f"--now không phải ISO-8601: {value}") from exc
    if parsed.tzinfo is None:
        raise ValueError("--now phải có timezone (ví dụ 2026-12-06T00:00:00Z)")
    return parsed.astimezone(timezone.utc)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Chuẩn hóa parser Parquet, tính LOC và xuất normalized feed"
    )
    parser.add_argument("--input-root", type=Path, default=DEFAULT_INPUT_ROOT)
    parser.add_argument("--output-root", type=Path, default=DEFAULT_OUTPUT_ROOT)
    parser.add_argument("--raw-root", type=Path, default=DEFAULT_RAW_ROOT)
    parser.add_argument("--delta-parquet-root", type=Path, default=DEFAULT_DELTA_PARQUET_ROOT)
    parser.add_argument("--delta-checkpoint-root", type=Path, default=DEFAULT_DELTA_CHECKPOINT_ROOT)
    parser.add_argument("--rules", type=Path, default=DEFAULT_RULES_PATH)
    parser.add_argument("--repo", action="append", default=[], help="Lọc repo=<id>")
    parser.add_argument("--force", action="store_true", help="Ghi đè output của repo")
    parser.add_argument("--driver-memory", default="4g")
    parser.add_argument("--shuffle-partitions", type=int, default=8)
    parser.add_argument(
        "--cores",
        type=int,
        default=0,
        help="Số lõi Spark dùng (0 = tất cả).",
    )
    parser.add_argument(
        "--broadcast-forest",
        choices=("auto", "true", "false"),
        default="auto",
    )
    parser.add_argument(
        "--now",
        default=None,
        help="Mốc tham chiếu ISO-8601 UTC cho date filter (mặc định: hiện tại)",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    _configure_stdio()
    args = parse_args(argv)

    try:
        reference_time = _parse_reference_time(args.now)
    except ValueError as exc:
        print(f"LỖI CẤU HÌNH: {exc}", file=sys.stderr)
        return 2

    if not args.input_root.is_dir():
        print(f"LỖI CẤU HÌNH: không có parser Parquet: {args.input_root}", file=sys.stderr)
        return 2

    try:
        from .cleaning import load_cleaning_rules
        from .pipeline import normalize_repositories, repo_dirs
        from .spark import create_spark_session
    except ImportError as exc:
        print(
            "LỖI: bước chuẩn hóa cần pyspark. Cài requirements ingestion "
            "hoặc dùng processing/.venv (đã có pyspark). "
            f"Chi tiết: {exc}",
            file=sys.stderr,
        )
        return 2

    try:
        rules = load_cleaning_rules(args.rules)
    except (OSError, ValueError) as exc:
        print(f"LỖI CẤU HÌNH: {exc}", file=sys.stderr)
        return 2

    selected_dirs = repo_dirs(args.input_root, args.repo)
    if args.repo and not selected_dirs:
        print(
            f"LỖI: không có repo khớp {args.repo} trong {args.input_root}",
            file=sys.stderr,
        )
        return 2
    if not selected_dirs:
        print(f"Không có repo=* trong {args.input_root}")
        return 0

    master = "local[*]" if args.cores <= 0 else f"local[{args.cores}]"
    try:
        spark = create_spark_session(
            app_name="churn-normalization",
            driver_memory=args.driver_memory,
            shuffle_partitions=args.shuffle_partitions,
            master=master,
        )
    except Exception as exc:  # noqa: BLE001 - báo lỗi môi trường rõ ràng
        print(f"LỖI: không tạo được SparkSession: {exc}", file=sys.stderr)
        return 1
    try:
        successes, failures = normalize_repositories(
            spark,
            args.input_root,
            args.output_root,
            rules,
            repos=args.repo,
            reference_time=reference_time,
            force=args.force,
            shuffle_partitions=args.shuffle_partitions,
            broadcast_forest=args.broadcast_forest,
            raw_root=args.raw_root,
            delta_parquet_root=args.delta_parquet_root,
            delta_checkpoint_root=args.delta_checkpoint_root,
        )
    finally:
        spark.stop()

    print("\n===== TỔNG KẾT =====")
    for meta in successes:
        if meta.get("status") == "success":
            print(
                f"  [{meta['repo']}] file_changes={meta['rows_file_changes']} "
                f"commits={meta['rows_commits']} ({meta['elapsed_seconds']}s)"
            )
        else:
            print(f"  [{meta['repo']}] {meta.get('status')}")
    print(f"Hoàn thành: {len(successes)} | Thất bại: {len(failures)}")
    if failures:
        for repo_id, reason in failures:
            print(f"  - {repo_id}: {reason}", file=sys.stderr)
        return 1
    return 0
