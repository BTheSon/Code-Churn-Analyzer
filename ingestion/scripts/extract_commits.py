"""CLI trích xuất raw Git log cho các mirror trong ``config/repos.yaml``.

Ví dụ::

    python -m ingestion.scripts.extract_commits --repo postgres
    python -m ingestion.scripts.extract_commits --overwrite replace
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from ingestion.config import (  # noqa: E402
    DEFAULT_CONFIG_PATH,
    OVERWRITE_POLICIES,
    load_extractor_config,
)
from ingestion.extractor import extract_all  # noqa: E402
from ingestion.scripts.clone_repos import ConfigError, configure_stdio, load_config  # noqa: E402


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--config",
        type=Path,
        default=DEFAULT_CONFIG_PATH,
        help=f"Đường dẫn repos.yaml (mặc định: {DEFAULT_CONFIG_PATH})",
    )
    parser.add_argument(
        "--repo",
        action="append",
        default=None,
        metavar="NAME",
        help="Chỉ trích xuất repository có tên này (lặp lại được)",
    )
    parser.add_argument("--git", default=None, help="Ghi đè Git executable")
    parser.add_argument("--raw-root", type=Path, default=None, help="Ghi đè thư mục raw")
    parser.add_argument(
        "--overwrite",
        choices=OVERWRITE_POLICIES,
        default=None,
        help="Chính sách khi đã có raw cũ (mặc định lấy từ config)",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    configure_stdio()
    args = parse_args(argv)

    try:
        repos, _disabled = load_config(Path(args.config))
        config = load_extractor_config(
            Path(args.config),
            git_executable=args.git,
            raw_root=args.raw_root,
            overwrite_policy=args.overwrite,
        )
    except ConfigError as exc:
        print(f"LỖI CẤU HÌNH: {exc}", file=sys.stderr)
        return 2
    except OSError as exc:
        print(f"LỖI CẤU HÌNH: {exc}", file=sys.stderr)
        return 2

    selected = [repo for repo in repos if repo.enabled]
    if args.repo:
        wanted = set(args.repo)
        known = {repo.name for repo in repos}
        unknown = sorted(wanted - known)
        if unknown:
            print(f"LỖI: không có repository trong config: {', '.join(unknown)}", file=sys.stderr)
            return 2
        selected = [repo for repo in selected if repo.name in wanted]

    if not selected:
        print("Không có repository nào cần trích xuất.")
        return 0

    try:
        results = extract_all(selected, config)
    except ConfigError as exc:
        print(f"LỖI CẤU HÌNH: {exc}", file=sys.stderr)
        return 2

    print(f"Trích xuất {len(results)} repository vào {config.raw_root}")
    for result in results:
        detail = (
            f"raw={result.raw_path} bytes={result.raw_size_bytes}"
            if result.ok
            else f"lỗi={result.error_class}: {result.error_message}"
        )
        print(f"  [{result.repo_id}] {result.state} ({result.duration_seconds:.2f}s) {detail}")

    failed = [result for result in results if not result.ok]
    print("\n===== TỔNG KẾT =====")
    print(f"Hoàn thành: {len(results) - len(failed)} | Thất bại: {len(failed)}")
    if failed:
        print("  Lỗi:")
        for result in failed:
            print(f"    - {result.repo_id}: {result.error_class}: {result.error_message}")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
