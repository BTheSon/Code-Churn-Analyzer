"""Quản lý mirror các repository khai báo trong config/repos.yaml.

- Clone lần đầu bằng ``git clone --mirror``.
- Các lần sau cập nhật bằng fetch theo mirror refspec ``+refs/*:refs/*``.
- Không tạo working tree, không clone lại repository đã tồn tại hợp lệ.
- Không tự động xóa thư mục có dữ liệu không hợp lệ.
"""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_CONFIG_PATH = PROJECT_ROOT / "config" / "repos.yaml"
DATA_ROOT = PROJECT_ROOT / "data" / "repos"
MIRROR_REFSPEC = "+refs/*:refs/*"
REQUIRED_FIELDS = ("name", "clone_url", "local_path")


class ConfigError(Exception):
    """Cấu hình repos.yaml không hợp lệ."""


class RepoError(Exception):
    """Một repository không thể clone/fetch/kiểm tra."""


@dataclass(frozen=True)
class Repo:
    name: str
    clone_url: str
    local_path: str
    target: Path
    enabled: bool
    description: str


def run_git(
    args: list[str],
    cwd: Path | None = None,
    *,
    git_executable: str = "git",
) -> None:
    """Chạy git, để git in trực tiếp tiến trình/lỗi ra console."""
    cmd = [git_executable, *args]
    print(f"  $ {' '.join(cmd)}", flush=True)
    try:
        subprocess.run(cmd, cwd=cwd, check=True)
    except FileNotFoundError as exc:
        raise RepoError("Không tìm thấy lệnh 'git' trong PATH") from exc
    except subprocess.CalledProcessError as exc:
        raise RepoError(f"git {' '.join(args)} thất bại (exit code {exc.returncode})") from exc


def probe_bare_repository(target: Path, *, git_executable: str = "git") -> bool:
    """Hỏi Git xem ``target`` có phải bare repository không.

    Dùng ``--git-dir`` thay vì dò thư mục ``.git`` để không nhầm với
    repository cha của project.
    """
    if not target.is_dir():
        return False
    try:
        result = subprocess.run(
            [git_executable, f"--git-dir={target}", "rev-parse", "--is-bare-repository"],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
        )
    except FileNotFoundError as exc:
        raise RepoError("Không tìm thấy lệnh 'git' trong PATH") from exc
    return result.returncode == 0 and result.stdout.strip() == "true"


def _is_under(path: Path, parent: Path) -> bool:
    try:
        path.relative_to(parent)
    except ValueError:
        return False
    return True


def load_config(config_path: Path) -> tuple[list[Repo], int]:
    """Đọc và kiểm tra toàn bộ repos.yaml.

    Trả về danh sách repository và số repository bị disabled.
    """
    if not config_path.is_file():
        raise ConfigError(f"Không tìm thấy file cấu hình: {config_path}")

    try:
        with config_path.open(encoding="utf-8") as f:
            data: Any = yaml.safe_load(f)
    except yaml.YAMLError as exc:
        raise ConfigError(f"YAML không hợp lệ trong {config_path}: {exc}") from exc

    if not isinstance(data, dict) or not isinstance(data.get("repositories"), list):
        raise ConfigError("Cấu hình phải là mapping có khóa 'repositories' là danh sách")
    if not data["repositories"]:
        raise ConfigError("Danh sách 'repositories' đang rỗng")

    data_root = DATA_ROOT.resolve()
    repos: list[Repo] = []
    seen_names: set[str] = set()
    seen_targets: set[str] = set()
    problems: list[str] = []

    for index, item in enumerate(data["repositories"], start=1):
        label = f"repositories[{index}]"
        if not isinstance(item, dict):
            problems.append(f"{label}: phải là mapping")
            continue

        missing = [field for field in REQUIRED_FIELDS if field not in item]
        if missing:
            problems.append(f"{label}: thiếu trường {', '.join(missing)}")
            continue

        name = item["name"]
        clone_url = item["clone_url"]
        local_path = item["local_path"]
        enabled = item.get("enabled", False)
        description = item.get("description", "")

        if not isinstance(name, str) or not name.strip():
            problems.append(f"{label}: 'name' phải là chuỗi không rỗng")
            continue
        if not isinstance(clone_url, str) or not clone_url.strip():
            problems.append(f"{label}: 'clone_url' phải là chuỗi không rỗng")
            continue
        if not isinstance(local_path, str) or not local_path.strip():
            problems.append(f"{label}: 'local_path' phải là chuỗi không rỗng")
            continue
        if not isinstance(enabled, bool):
            problems.append(f"{label}: 'enabled' phải là true/false")
            continue
        if not isinstance(description, str):
            problems.append(f"{label}: 'description' phải là chuỗi")
            continue

        name = name.strip()
        clone_url = clone_url.strip()
        local_path = local_path.strip()

        if name in seen_names:
            problems.append(f"{label}: 'name' bị trùng: {name}")
            continue

        target = Path(local_path)
        if not target.is_absolute():
            target = PROJECT_ROOT / target
        target = target.resolve()

        # Mọi mirror phải nằm trong data/repos theo tiêu chí nghiệm thu.
        if target == data_root or not _is_under(target, data_root):
            problems.append(f"{label}: 'local_path' phải nằm trong {DATA_ROOT}")
            continue

        target_key = os.path.normcase(str(target))
        if target_key in seen_targets:
            problems.append(f"{label}: 'local_path' bị trùng: {target}")
            continue

        seen_names.add(name)
        seen_targets.add(target_key)
        repos.append(
            Repo(
                name=name,
                clone_url=clone_url,
                local_path=local_path,
                target=target,
                enabled=enabled,
                description=description,
            )
        )

    if problems:
        raise ConfigError("Cấu hình không hợp lệ:\n" + "\n".join(f"  - {p}" for p in problems))

    return repos, sum(1 for repo in repos if not repo.enabled)


def clone_mirror(repo: Repo, *, git_executable: str = "git") -> None:
    """Clone lần đầu vào ``target``; không xóa dữ liệu nếu thất bại."""
    repo.target.parent.mkdir(parents=True, exist_ok=True)
    run_git(["clone", "--mirror", repo.clone_url, str(repo.target)], git_executable=git_executable)

    if not probe_bare_repository(repo.target, git_executable=git_executable):
        raise RepoError(
            f"Clone xong nhưng {repo.target} không phải bare repository; "
            "giữ nguyên thư mục để kiểm tra thủ công"
        )


def update_mirror(repo: Repo, *, git_executable: str = "git") -> None:
    """Cập nhật mirror hiện có bằng refspec đầy đủ của chế độ mirror."""
    run_git(
        ["fetch", "--prune", "origin", MIRROR_REFSPEC],
        cwd=repo.target,
        git_executable=git_executable,
    )

    if not probe_bare_repository(repo.target, git_executable=git_executable):
        raise RepoError(f"{repo.target} không còn là bare repository sau khi fetch")


def sync_repo(repo: Repo, *, git_executable: str = "git") -> str:
    """Đồng bộ một repository, trả về 'cloned' hoặc 'fetched'."""
    target = repo.target

    if target.exists() and not target.is_dir():
        raise RepoError(f"{target} đã tồn tại nhưng không phải thư mục; không tự xóa")

    if target.is_dir() and any(target.iterdir()):
        if not probe_bare_repository(target, git_executable=git_executable):
            raise RepoError(
                f"{target} đã tồn tại nhưng không phải bare Git repository; "
                "không tự xóa, cần xử lý thủ công"
            )
        update_mirror(repo, git_executable=git_executable)
        return "fetched"

    # Thư mục không tồn tại hoặc rỗng: an toàn để clone vào.
    clone_mirror(repo, git_executable=git_executable)
    return "cloned"


def configure_stdio() -> None:
    """Tránh UnicodeEncodeError khi console Windows dùng code page cũ."""
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(encoding="utf-8", errors="replace")
        except (AttributeError, OSError):
            pass


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--config",
        type=Path,
        default=DEFAULT_CONFIG_PATH,
        help=f"Đường dẫn repos.yaml (mặc định: {DEFAULT_CONFIG_PATH})",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    configure_stdio()
    args = parse_args(argv)

    try:
        repos, disabled_count = load_config(args.config)
    except ConfigError as exc:
        print(f"LỖI CẤU HÌNH: {exc}", file=sys.stderr)
        return 2

    enabled_repos = [repo for repo in repos if repo.enabled]
    if not enabled_repos:
        print(
            f"Không có repository nào được bật (enabled: true); "
            f"bỏ qua {disabled_count} repository disabled."
        )
        return 0

    print(
        f"Đồng bộ {len(enabled_repos)} repository đang bật "
        f"({disabled_count} repository disabled sẽ bỏ qua) vào {DATA_ROOT}"
    )

    cloned: list[str] = []
    fetched: list[str] = []
    failed: list[tuple[str, str]] = []

    for repo in enabled_repos:
        print(f"\n[{repo.name}] {repo.clone_url}", flush=True)
        try:
            action = sync_repo(repo)
        except RepoError as exc:
            print(f"  -> LỖI: {exc}", file=sys.stderr, flush=True)
            failed.append((repo.name, str(exc)))
            continue
        if action == "cloned":
            cloned.append(repo.name)
        else:
            fetched.append(repo.name)
        print(f"  -> {action}: {repo.target}")

    print("\n===== TỔNG KẾT =====")
    print(f"Enabled: {len(enabled_repos)} | Disabled (bỏ qua): {disabled_count}")
    print(f"Clone thành công: {len(cloned)}")
    print(f"Fetch thành công: {len(fetched)}")
    print(f"Thất bại: {len(failed)}")
    if cloned:
        print("  Clone:", ", ".join(cloned))
    if fetched:
        print("  Fetch:", ", ".join(fetched))
    if failed:
        print("  Lỗi:")
        for name, reason in failed:
            print(f"    - {name}: {reason}")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
