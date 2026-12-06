"""CLI trích xuất raw Git log cho các mirror trong ``config/repos.yaml``.

Ví dụ::

    python -m ingestion.scripts.extract_commits --repo postgres --mode bootstrap
    python -m ingestion.scripts.extract_commits --repo postgres --mode incremental
    python -m ingestion.scripts.extract_commits --repo postgres --mode bootstrap --force-full

``bootstrap`` ghi ``history.raw``; ``incremental`` chỉ ghi delta và cập nhật
``extractor.state.json``. Trạng thái lần chạy nằm ở ``extractor.status.json``.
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
from ingestion.extractor import MODES, extract_all  # noqa: E402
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
    parser.add_argument(
        "--mode",
        choices=MODES,
        default="bootstrap",
        help="bootstrap: toàn bộ lịch sử; incremental: chỉ commit mới (mặc định: bootstrap)",
    )
    parser.add_argument(
        "--force-full",
        action="store_true",
        help="Quarantine raw/state cũ và bootstrap lại (dùng sau force-push/rewrite)",
    )
    parser.add_argument(
        "--no-fetch",
        action="store_true",
        help="Không clone/fetch mirror; chỉ dùng mirror hiện có",
    )
    parser.add_argument(
        "--from-commit",
        default=None,
        metavar="HASH",
        help="Ghi đè commit mốc cho incremental (chỉ dùng với đúng một repository)",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    configure_stdio()
    args = parse_args(argv)

    if args.from_commit and (args.mode != "incremental" or args.force_full):
        print(
            "LỖI CLI: --from-commit chỉ dùng với --mode incremental và không kèm --force-full",
            file=sys.stderr,
        )
        return 2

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

    if args.from_commit and len(selected) != 1:
        print(
            "LỖI CLI: --from-commit chỉ dùng khi chọn đúng một repository",
            file=sys.stderr,
        )
        return 2

    if not selected:
        print("Không có repository nào cần trích xuất.")
        return 0

    try:
        results = extract_all(
            selected,
            config,
            mode=args.mode,
            force_full=args.force_full,
            fetch=not args.no_fetch,
            from_commit=args.from_commit,
        )
    except ConfigError as exc:
        print(f"LỖI CẤU HÌNH: {exc}", file=sys.stderr)
        return 2

    print(
        f"Trích xuất {len(results)} repository (mode={args.mode}) vào {config.raw_root}"
    )
    for result in results:
        if result.state == "completed":
            detail = (
                f"raw={result.raw_path} commits={result.commits_selected} "
                f"bytes={result.raw_size_bytes}"
            )
        elif result.state == "no_new_commits":
            detail = "không có commit mới, không tạo raw"
        else:
            detail = f"lỗi={result.error_class}: {result.error_message}"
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
