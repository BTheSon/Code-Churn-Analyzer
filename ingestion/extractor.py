"""Trích xuất raw ``git log --numstat -z`` trực tiếp xuống file.

Nguyên tắc:

- Không nạp raw log vào RAM: stdout của Git được ghi thẳng vào file ``.partial``.
- stderr của Git ghi vào file log riêng.
- Chỉ công bố ``history.raw`` sau khi Git kết thúc với exit code 0.
- Không tự nối lần chạy mới vào file ``.partial`` còn dở.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

from .config import ExtractorConfig, RepoPaths, paths_for_repo
from .scripts.clone_repos import Repo

COMMIT_FORMAT = "--COMMIT--%x00%H%x00%P%x00%aI%x00%an%x00%ae%x00%s%x00%b"


class ExtractorError(Exception):
    """Lỗi có thể phân loại của bước trích xuất."""

    error_class = "ExtractorError"


class GitNotFoundError(ExtractorError):
    error_class = "GitNotFound"


class RepositoryError(ExtractorError):
    error_class = "RepositoryError"


class OutputPolicyError(ExtractorError):
    error_class = "OutputPolicyError"


class GitExecutionError(ExtractorError):
    error_class = "GitExecutionError"

    def __init__(self, message: str, exit_code: int) -> None:
        super().__init__(message)
        self.exit_code = exit_code


class OutputWriteError(ExtractorError):
    error_class = "OutputWriteError"


@dataclass(frozen=True)
class ExtractionResult:
    repo_id: str
    repo_name: str
    repository_path: Path
    state: str
    raw_path: Path | None
    partial_path: Path | None
    log_path: Path
    status_path: Path
    git_exit_code: int | None
    raw_size_bytes: int | None
    duration_seconds: float
    error_class: str | None
    error_message: str | None

    @property
    def ok(self) -> bool:
        return self.state == "completed"


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _iso(moment: datetime) -> str:
    return moment.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _append_log(log_path: Path, message: str) -> None:
    try:
        log_path.parent.mkdir(parents=True, exist_ok=True)
        with log_path.open("a", encoding="utf-8", newline="\n") as log:
            log.write(f"{_iso(_utc_now())} {message}\n")
    except OSError:
        # Logging không được làm hỏng quá trình trích xuất.
        pass

def build_git_command(repository_path: Path, git_executable: str) -> list[str]:
    """Tạo argv Git cố định byte cho raw log (không dùng shell)."""
    return [
        git_executable,
        "-c", "core.quotepath=false",
        "-c", "log.showSignature=false",   # chặn output GPG chen vào log
        "-c", "i18n.logOutputEncoding=UTF-8",
        "--no-pager",
        "-C", str(repository_path),
        "log",
        "--all",
        "--root",
        "--diff-merges=first-parent",      # merge có numstat so với cha đầu (git >= 2.31)
        "--no-renames",                    # rename = xóa + thêm, không cần old_path
        "--no-mailmap",                    # giữ tên/email gốc, không bị .mailmap đổi
        "--no-show-signature",
        "--encoding=UTF-8",
        f"--format={COMMIT_FORMAT}",
        "--numstat",
        "-z",
        "--no-ext-diff",
        "--no-textconv",
        "--no-color",
    ]


def validate_git(git_executable: str) -> None:
    try:
        proc = subprocess.run(
            [git_executable, "--version"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            check=False,
        )
    except FileNotFoundError as exc:
        raise GitNotFoundError(f"Không tìm thấy Git executable: {git_executable}") from exc
    except OSError as exc:
        raise GitNotFoundError(f"Không chạy được Git executable {git_executable}: {exc}") from exc

    if proc.returncode != 0:
        raise GitNotFoundError(
            f"Git executable {git_executable} trả exit code {proc.returncode} khi kiểm tra"
        )


def validate_repository(git_executable: str, repository_path: Path) -> None:
    if not repository_path.is_dir():
        raise RepositoryError(f"Repository không tồn tại hoặc không phải thư mục: {repository_path}")

    try:
        proc = subprocess.run(
            [git_executable, "-C", str(repository_path), "rev-parse", "--git-dir"],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            check=False,
        )
    except FileNotFoundError as exc:
        raise GitNotFoundError(f"Không tìm thấy Git executable: {git_executable}") from exc

    if proc.returncode != 0:
        detail = (proc.stderr or "").strip().splitlines()
        reason = detail[-1] if detail else "không phải Git repository"
        raise RepositoryError(f"{repository_path} không phải Git repository: {reason[:300]}")


def prepare_outputs(paths: RepoPaths, overwrite_policy: str) -> None:
    """Áp dụng chính sách overwrite trước khi chạy Git."""
    existing = [
        path
        for path in (paths.raw_path, paths.partial_path, paths.log_path, paths.status_path)
        if path.exists()
    ]
    if not existing:
        return

    listing = ", ".join(path.name for path in existing)
    if overwrite_policy == "refuse":
        raise OutputPolicyError(
            f"Đã có output cũ ({listing}) trong {paths.raw_path.parent}; "
            "dùng overwrite_policy=replace nếu muốn tạo lại"
        )

    stamp = _utc_now().strftime("%Y%m%dT%H%M%SZ")
    quarantine_dir = paths.raw_dir / "quarantine" / stamp
    quarantine_dir.mkdir(parents=True, exist_ok=True)
    for path in existing:
        try:
            shutil.move(str(path), str(quarantine_dir / path.name))
        except OSError as exc:
            raise OutputWriteError(f"Không chuyển được {path} vào quarantine: {exc}") from exc


def run_git_to_file(argv: list[str], partial_path: Path, log_path: Path) -> int:
    """Chạy Git với stdout ghi thẳng xuống file, không qua pipe/RAM."""
    try:
        partial_path.parent.mkdir(parents=True, exist_ok=True)
        log_path.parent.mkdir(parents=True, exist_ok=True)
    except OSError as exc:
        raise OutputWriteError(f"Không tạo được thư mục output: {exc}") from exc

    _append_log(log_path, "start git log")
    try:
        with partial_path.open("wb") as out, log_path.open("ab") as err:
            proc = subprocess.Popen(argv, stdout=out, stderr=err, shell=False)
            exit_code = proc.wait()
            out.flush()
            os.fsync(out.fileno())
    except FileNotFoundError as exc:
        raise GitNotFoundError(f"Không tìm thấy Git executable: {argv[0]}") from exc
    except OSError as exc:
        raise OutputWriteError(f"Không ghi được raw log: {exc}") from exc

    _append_log(log_path, f"git exit code {exit_code}")
    return exit_code


def write_status(status_path: Path, payload: dict[str, object]) -> None:
    status_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = status_path.with_name(status_path.name + ".tmp")
    try:
        with tmp_path.open("w", encoding="utf-8", newline="\n") as f:
            json.dump(payload, f, indent=2, ensure_ascii=False)
            f.write("\n")
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp_path, status_path)
    except OSError as exc:
        raise OutputWriteError(f"Không ghi được status {status_path}: {exc}") from exc


def extract_repo(repo: Repo, config: ExtractorConfig) -> ExtractionResult:
    """Trích xuất một repository; không raise cho lỗi trích xuất thông thường."""
    paths = paths_for_repo(repo, config)
    started_at = _utc_now()
    started_monotonic = time.monotonic()

    git_exit_code: int | None = None
    raw_size: int | None = None
    error: ExtractorError | None = None

    try:
        validate_git(config.git_executable)
        validate_repository(config.git_executable, paths.repository_path)
        prepare_outputs(paths, config.overwrite_policy)
        _append_log(
            paths.log_path,
            f"repo={paths.repo_id} repository={paths.repository_path} raw={paths.raw_path}",
        )
        argv = build_git_command(paths.repository_path, config.git_executable)
        git_exit_code = run_git_to_file(argv, paths.partial_path, paths.log_path)
        if git_exit_code != 0:
            raise GitExecutionError(f"git log kết thúc với exit code {git_exit_code}", git_exit_code)
        os.replace(paths.partial_path, paths.raw_path)
        raw_size = paths.raw_path.stat().st_size
    except ExtractorError as exc:
        error = exc

    finished_at = _utc_now()
    duration = round(time.monotonic() - started_monotonic, 3)
    partial_exists = paths.partial_path.is_file()

    if error is None:
        state = "completed"
        _append_log(paths.log_path, f"completed raw={paths.raw_path} bytes={raw_size}")
    else:
        state = "failed"
        _append_log(paths.log_path, f"failed class={error.error_class} error={error}")
        if raw_size is None and partial_exists:
            try:
                raw_size = paths.partial_path.stat().st_size
            except OSError:
                raw_size = None

    result = ExtractionResult(
        repo_id=paths.repo_id,
        repo_name=repo.name,
        repository_path=paths.repository_path,
        state=state,
        raw_path=paths.raw_path if state == "completed" else None,
        partial_path=paths.partial_path if partial_exists else None,
        log_path=paths.log_path,
        status_path=paths.status_path,
        git_exit_code=git_exit_code,
        raw_size_bytes=raw_size,
        duration_seconds=duration,
        error_class=None if error is None else error.error_class,
        error_message=None if error is None else str(error),
    )

    payload = {
        "repo_id": result.repo_id,
        "repo_name": result.repo_name,
        "repository_path": str(result.repository_path),
        "state": result.state,
        "raw_path": None if result.raw_path is None else str(result.raw_path),
        "partial_path": None if result.partial_path is None else str(result.partial_path),
        "log_path": str(result.log_path),
        "git_exit_code": result.git_exit_code,
        "raw_size_bytes": result.raw_size_bytes,
        "started_at": _iso(started_at),
        "finished_at": _iso(finished_at),
        "duration_seconds": result.duration_seconds,
        "error_class": result.error_class,
        "error_message": result.error_message,
    }
    try:
        write_status(paths.status_path, payload)
    except OutputWriteError as exc:
        _append_log(paths.log_path, f"status write failed: {exc}")

    return result


def extract_all(repos: list[Repo], config: ExtractorConfig) -> list[ExtractionResult]:
    """Trích xuất tuần tự danh sách repository đã được lọc."""
    if len(repos) != 1 and (
        config.repository_path or config.raw_output_path or config.stderr_log_path
    ):
        from .scripts.clone_repos import ConfigError

        raise ConfigError(
            "extractor.repository_path/raw_output_path/stderr_log_path chỉ dùng được "
            "khi chọn đúng một repository"
        )

    return [extract_repo(repo, config) for repo in repos]
