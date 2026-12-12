"""CLI `python -m tools.ch_sync` theo parquet-sync-contract §7."""

from __future__ import annotations

import argparse
import logging
import re
import sys
from datetime import date
from pathlib import Path

from .errors import SyncConfigError, SyncError
from .filters import Filters
from .manifest import load_manifest
from .registry import load_registry
from .runner import SyncReport, run_rebuild_daily, run_sync

LOG_FORMAT = "%(levelname)s %(message)s"
_MONTH_RE = re.compile(r"^(\d{4})-(0[1-9]|1[0-2])$")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m tools.ch_sync",
        description="Đồng bộ Parquet có sẵn vào ClickHouse (không tính metric).",
    )
    parser.add_argument("--manifest", type=Path, help="Manifest JSON của batch")
    parser.add_argument("--dataset", help="cleaned | metrics | risk | logical table trong registry")
    parser.add_argument("--repo", action="append", default=[], help="Lọc repo_id (lặp lại được)")
    parser.add_argument("--from-week", help="Tuần bắt đầu (thứ Hai, YYYY-MM-DD)")
    parser.add_argument("--to-week", help="Tuần kết thúc (thứ Hai, YYYY-MM-DD)")
    parser.add_argument("--source-version", help="Bắt buộc khi không dùng manifest (GAP-21)")
    parser.add_argument("--mode", help="Ghi đè mode ghi của registry/manifest")
    parser.add_argument("--force", action="store_true", help="Cho phép ghi đè source_version cũ")
    parser.add_argument("--dry-run", action="store_true", help="Chỉ validate và in kế hoạch")
    parser.add_argument(
        "--rebuild-daily-activity",
        action="append",
        default=[],
        metavar="YYYY-MM",
        help="Rebuild daily_activity cho tháng (lặp lại được)",
    )
    parser.add_argument("--root", type=Path, default=Path("."), help="Gốc repo để resolve path")
    parser.add_argument("--registry", type=Path, help="Registry YAML thay thế")
    parser.add_argument("--log-level", default="INFO")
    return parser


def main(argv: list[str] | None = None) -> int:
    _configure_console()
    args = build_parser().parse_args(argv)
    logging.basicConfig(level=getattr(logging, str(args.log_level).upper(), logging.INFO), format=LOG_FORMAT)

    try:
        if args.rebuild_daily_activity:
            return _cmd_rebuild_daily(args)
        return _cmd_sync(args)
    except SyncError as exc:
        print(f"LỖI: {exc.message}", file=sys.stderr)
        return exc.exit_code
    except Exception as exc:  # noqa: BLE001 - CLI phải trả exit code, không traceback
        print(f"LỖI không mong đợi: {exc}", file=sys.stderr)
        logging.getLogger("tools.ch_sync").exception("sync thất bại")
        return 1


def _cmd_sync(args: argparse.Namespace) -> int:
    if bool(args.manifest) == bool(args.dataset):
        raise SyncConfigError("Cần đúng một trong --manifest hoặc --dataset")

    filters = Filters(
        repos=tuple(sorted({repo for repo in args.repo if repo})),
        week_from=_parse_week("--from-week", args.from_week),
        week_to=_parse_week("--to-week", args.to_week),
    )
    registry = load_registry(args.registry)

    if args.manifest:
        manifest = load_manifest(args.manifest, args.root, registry)
        report = run_sync(
            manifest=manifest,
            filters=filters,
            mode=args.mode,
            dry_run=args.dry_run,
            force=args.force,
            root=args.root,
            registry=registry,
        )
    else:
        report = run_sync(
            dataset=args.dataset,
            source_version=args.source_version,
            filters=filters,
            mode=args.mode,
            dry_run=args.dry_run,
            force=args.force,
            root=args.root,
            registry=registry,
        )

    _print_report(report)
    return 0


def _cmd_rebuild_daily(args: argparse.Namespace) -> int:
    if args.manifest or args.dataset:
        raise SyncConfigError("--rebuild-daily-activity không đi cùng --manifest/--dataset")
    months = [_parse_month(item) for item in args.rebuild_daily_activity]
    if args.dry_run:
        print("DRY-RUN rebuild daily_activity: " + ", ".join(months))
        return 0
    run_rebuild_daily(months)
    return 0


def _print_report(report: SyncReport) -> None:
    header = "DRY-RUN" if report.dry_run else "KẾT QUẢ SYNC"
    print(f"{header} (source_version={report.source_version})")
    for plan in report.plans:
        months = ",".join(plan.months_sorted) or "-"
        print(
            f"  - {plan.mapping.logical_table} -> {plan.mapping.target}"
            f" | mode={plan.mode}"
            f" | rows={plan.total_rows}"
            f" | months={months}"
            f" | checksum={plan.checksum}"
        )
        for warning in plan.warnings:
            print(f"      cảnh báo: {warning}")
    for outcome in report.outcomes:
        status = "skipped" if outcome.skipped else "committed"
        print(f"      {outcome.logical_table} {outcome.month}: {status} rows={outcome.rows}")


def _parse_week(flag: str, raw: str | None) -> date | None:
    if raw is None:
        return None
    try:
        value = date.fromisoformat(raw.strip()[:10])
    except ValueError as exc:
        raise SyncConfigError(f"{flag} không phải ngày hợp lệ: {raw!r}") from exc
    if value.weekday() != 0:
        raise SyncConfigError(f"{flag} phải là thứ Hai, nhận {value.isoformat()}")
    return value


def _configure_console() -> None:
    """Console Windows mặc định cp1252 không in được tiếng Việt."""

    for stream in (sys.stdout, sys.stderr):
        reconfigure = getattr(stream, "reconfigure", None)
        if reconfigure is None:
            continue
        try:
            reconfigure(encoding="utf-8")
        except Exception:  # pragma: no cover - console đặc biệt
            pass


def _parse_month(raw: str) -> str:
    match = _MONTH_RE.match(raw.strip())
    if not match:
        raise SyncConfigError(f"--rebuild-daily-activity phải có dạng YYYY-MM, nhận {raw!r}")
    return f"{match.group(1)}{match.group(2)}"
