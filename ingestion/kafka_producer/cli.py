"""CLI: python -m ingestion.kafka_producer."""

from __future__ import annotations

import argparse
import json
import logging
import sys
from pathlib import Path

from .config import ProducerConfig
from .errors import ConfigError, ProducerError
from .feed import discover_repos
from .runner import run
from .transport import ConfluentEventTransport

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_OUTPUT_ROOT = PROJECT_ROOT / "data" / "cleaned"


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m ingestion.kafka_producer",
        description="Phát normalized feed sang Kafka topic commits.raw",
    )
    parser.add_argument("--repo", action="append", metavar="REPO_ID", help="Chỉ phát một repo (lặp lại được)")
    parser.add_argument(
        "--mode",
        choices=("bootstrap", "incremental"),
        default="bootstrap",
        help="bootstrap: toàn bộ feed; incremental: hiện phát lại normalized feed của repo, dựa vào chống trùng ở consumer/sink",
    )
    parser.add_argument("--dry-run", action="store_true", help="Serialize và đếm event, không gửi Kafka")
    parser.add_argument("--output-root", type=Path, default=DEFAULT_OUTPUT_ROOT, help="Thư mục normalized Parquet")
    parser.add_argument("--bootstrap-servers", help="Ghi đè KAFKA_BOOTSTRAP_SERVERS")
    parser.add_argument("--topic", help="Ghi đè KAFKA_TOPIC")
    parser.add_argument("--acks", choices=("0", "1", "all"), help="Ghi đè KAFKA_ACKS")
    parser.add_argument("--retries", type=int, help="Ghi đè KAFKA_RETRIES")
    parser.add_argument("--security-protocol", help="Ghi đè KAFKA_SECURITY_PROTOCOL")
    parser.add_argument("--no-idempotence", action="store_true", help="Tắt enable.idempotence")
    parser.add_argument("--progress-every", type=int, default=1000, help="Log tiến độ mỗi N commit (0 = tắt)")
    parser.add_argument("--log-level", default="INFO", choices=("DEBUG", "INFO", "WARNING", "ERROR"))
    return parser


def _config_from_args(args: argparse.Namespace) -> ProducerConfig:
    overrides = {
        "bootstrap_servers": args.bootstrap_servers,
        "topic": args.topic,
        "acks": args.acks,
        "retries": args.retries,
        "security_protocol": args.security_protocol,
    }
    if args.no_idempotence:
        overrides["idempotence"] = False
    return ProducerConfig.from_env(**overrides)


def _print_summary(summary, dry_run: bool) -> None:
    prefix = "Dry-run" if dry_run else "Đã gửi"
    print(
        f"{prefix}: events={summary.events} "
        f"(commit={summary.commits}, file_change={summary.file_changes}), "
        f"repos={summary.repos}, weeks={summary.weeks}, "
        f"skipped_commits={summary.skipped_commits}, "
        f"topic={summary.topic}, duration={summary.duration_s}s"
    )
    if dry_run and summary.sample_event is not None:
        sample = json.dumps(summary.sample_event, ensure_ascii=False, indent=2)
        print("Sample commit event:")
        print(sample)


def _configure_stdio() -> None:
    """Tránh UnicodeEncodeError khi console Windows dùng code page cũ."""

    for stream in (sys.stdout, sys.stderr):
        reconfigure = getattr(stream, "reconfigure", None)
        if reconfigure is None:
            continue
        try:
            reconfigure(encoding="utf-8", errors="replace")
        except (ValueError, OSError):  # pragma: no cover - stream đặc biệt
            pass


def main(argv: list[str] | None = None) -> int:
    _configure_stdio()
    args = build_parser().parse_args(argv)
    logging.basicConfig(
        level=getattr(logging, args.log_level),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    try:
        root = args.output_root
        if not root.is_dir():
            raise ConfigError(f"Không tìm thấy thư mục normalized feed: {root}")

        config = _config_from_args(args)
        if args.mode == "incremental":
            logging.getLogger(__name__).warning(
                "mode=incremental hiện phát lại normalized feed của repo và dựa vào chống trùng ở consumer/sink"
            )

        known = set(discover_repos(root))
        requested = sorted(set(args.repo)) if args.repo else sorted(known)
        unknown = sorted(set(requested) - known)
        if unknown:
            raise ConfigError(
                "Repo không có trong normalized feed: " + ", ".join(unknown)
                + (f". Có sẵn: {', '.join(sorted(known))}" if known else "")
            )
        if not requested:
            print(f"Không tìm thấy repo nào trong {root}")
            return 0

        transport = None if args.dry_run else ConfluentEventTransport(config)
        summary = run(
            root=root,
            repo_ids=requested,
            config=config,
            transport=transport,
            dry_run=args.dry_run,
            progress_every=args.progress_every,
        )
        _print_summary(summary, args.dry_run)
        return 0
    except ConfigError as exc:
        print(f"Lỗi cấu hình: {exc}", file=sys.stderr)
        return 2
    except ProducerError as exc:
        print(f"Lỗi: {exc}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        print("Đã hủy.", file=sys.stderr)
        return 1