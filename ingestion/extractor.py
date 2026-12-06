"""Trích xuất raw ``git log --numstat -z`` trực tiếp xuống file.

Hai chế độ:

- ``bootstrap``: trích toàn bộ lịch sử vào ``history.raw`` (hành vi cũ).
- ``incremental``: chỉ trích commit mới vào ``deltas/<from>-<to>.raw`` và cập nhật
  ``extractor.state.json``; ``history.raw`` không bị sửa.

Nguyên tắc giữ nguyên: không nạp raw vào RAM, atomic publish, không dùng shell,
không đổi parser/checkpoint.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import tempfile
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .config import ExtractorConfig, RepoPaths, paths_for_repo
from .scripts import clone_repos
from .scripts.clone_repos import ConfigError, Repo, RepoError

COMMIT_FORMAT = "--COMMIT--%x00%H%x00%P%x00%aI%x00%an%x00%ae%x00%s%x00%b"

STATE_VERSION = 1
MODES = ("bootstrap", "incremental")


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


class IncrementalStateError(ExtractorError):
    error_class = "IncrementalStateError"


class RewriteDetectedError(ExtractorError):
    error_class = "RewriteDetected"


@dataclass(frozen=True)
class _ModeOutcome:
    state: str
    raw_path: Path | None = None
    from_commit: str | None = None
    to_commit: str | None = None
    commits: int | None = None
    git_exit_code: int | None = None
    partial_path: Path | None = None


@dataclass(frozen=True)
class ExtractionResult:
    repo_id: str
    repo_name: str
    repository_path: Path
    mode: str
    state: str
    from_commit: str | None
    to_commit: str | None
    commits_selected: int | None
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
        return self.state in ("completed", "no_new_commits")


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


def build_git_command(
    repository_path: Path,
    git_executable: str,
    *,
    exclude_tips: list[str] | None = None,
) -> list[str]:
    """Tạo argv Git cố định byte cho raw log (không dùng shell).

    ``exclude_tips`` chỉ dùng cho incremental: danh sách ref tip đã xử lý được
    truyền qua ``--stdin`` dạng ``^<hash>``, nên Git loại toàn bộ lịch sử đã
    xử lý trên mọi nhánh thay vì chỉ một commit mốc.
    """
    argv = [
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
    if exclude_tips:
        argv.append("--stdin")
    return argv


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


def ensure_mirror(repo: Repo, config: ExtractorConfig, *, fetch: bool) -> None:
    """Clone mirror nếu chưa có, fetch nếu có (trừ khi ``fetch=False``)."""
    try:
        if fetch:
            clone_repos.sync_repo(repo, git_executable=config.git_executable)
        else:
            validate_repository(config.git_executable, repo.target)
    except RepoError as exc:
        raise RepositoryError(str(exc)) from exc
    except OSError as exc:
        raise RepositoryError(f"Không đồng bộ được mirror {repo.target}: {exc}") from exc


def _git_capture(
    argv: list[str],
    *,
    input_text: str | None = None,
) -> subprocess.CompletedProcess[str]:
    try:
        return subprocess.run(
            argv,
            input=input_text,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            check=False,
        )
    except FileNotFoundError as exc:
        raise GitNotFoundError(f"Không tìm thấy Git executable: {argv[0]}") from exc
    except OSError as exc:
        raise GitNotFoundError(f"Không chạy được Git executable {argv[0]}: {exc}") from exc


def _rev_list(argv: list[str], *, input_text: str | None = None) -> str:
    proc = _git_capture(argv, input_text=input_text)
    if proc.returncode != 0:
        detail = (proc.stderr or "").strip().splitlines()
        reason = detail[-1] if detail else "git rev-list thất bại"
        raise GitExecutionError(f"{reason[:300]}", proc.returncode)
    return proc.stdout.strip()


def newest_commit(git_executable: str, repository_path: Path) -> str | None:
    output = _rev_list(
        [git_executable, "-C", str(repository_path), "rev-list", "--all", "-n", "1"]
    )
    return output or None


def head_commit(git_executable: str, repository_path: Path) -> str | None:
    """Commit của nhánh mặc định (HEAD của mirror); None nếu mirror rỗng."""
    proc = _git_capture(
        [git_executable, "-C", str(repository_path), "rev-parse", "--verify", "-q", "HEAD"]
    )
    if proc.returncode != 0:
        return None
    return proc.stdout.strip() or None


def all_ref_tips(git_executable: str, repository_path: Path) -> list[str]:
    """Trả về hash của mọi ref tip (đã dedupe, sắp xếp) để loại lịch sử đã xử lý."""
    proc = _git_capture(
        [git_executable, "-C", str(repository_path), "for-each-ref", "--format=%(objectname)"]
    )
    if proc.returncode != 0:
        detail = (proc.stderr or "").strip().splitlines()
        reason = detail[-1] if detail else "git for-each-ref thất bại"
        raise GitExecutionError(f"{reason[:300]}", proc.returncode)
    return sorted({line.strip() for line in proc.stdout.splitlines() if line.strip()})


def _exclusion_input(tips: list[str]) -> str:
    return "".join(f"^{tip}\n" for tip in tips)


def count_all_commits(git_executable: str, repository_path: Path) -> int:
    output = _rev_list(
        [git_executable, "-C", str(repository_path), "rev-list", "--all", "--count"]
    )
    try:
        return int(output)
    except ValueError as exc:
        raise GitExecutionError(f"git rev-list trả số commit không hợp lệ: {output!r}", 128) from exc


def count_new_commits(git_executable: str, repository_path: Path, exclude_tips: list[str]) -> int:
    output = _rev_list(
        [
            git_executable,
            "-C", str(repository_path),
            "rev-list",
            "--all",
            "--stdin",
            "--count",
        ],
        input_text=_exclusion_input(exclude_tips),
    )
    try:
        return int(output)
    except ValueError as exc:
        raise GitExecutionError(f"git rev-list trả số commit không hợp lệ: {output!r}", 128) from exc


def newest_new_commit(
    git_executable: str,
    repository_path: Path,
    exclude_tips: list[str],
) -> str:
    output = _rev_list(
        [
            git_executable,
            "-C", str(repository_path),
            "rev-list",
            "--all",
            "--stdin",
            "-n", "1",
        ],
        input_text=_exclusion_input(exclude_tips),
    )
    if not output:
        raise GitExecutionError("Không xác định được commit mới nhất của delta", 128)
    return output


def commit_author_date(git_executable: str, repository_path: Path, commit: str) -> str | None:
    proc = _git_capture(
        [git_executable, "-C", str(repository_path), "show", "-s", "--format=%aI", commit]
    )
    if proc.returncode != 0:
        return None
    return proc.stdout.strip() or None


def _commit_exists(git_executable: str, repository_path: Path, commit: str) -> bool:
    proc = _git_capture(
        [
            git_executable,
            "-C", str(repository_path),
            "cat-file", "-e", f"{commit}^{{commit}}",
        ]
    )
    return proc.returncode == 0


def _commit_reachable(git_executable: str, repository_path: Path, commit: str) -> bool:
    """Kiểm tra commit còn reachable từ ít nhất một ref của mirror."""
    proc = _git_capture(
        [
            git_executable,
            "-C", str(repository_path),
            "for-each-ref",
            "--contains", commit,
            "--count=1",
            "--sort=-committerdate",
            "--format=%(refname)",
        ]
    )
    if proc.returncode == 0:
        return bool(proc.stdout.strip())

    # Fallback cho Git cũ không hỗ trợ --contains của for-each-ref.
    for args in (
        ["branch", "-a", "--contains", commit, "--format=%(refname)"],
        ["tag", "--contains", commit, "--format=%(refname)"],
    ):
        fallback = _git_capture([git_executable, "-C", str(repository_path), *args])
        if fallback.returncode != 0:
            detail = (fallback.stderr or "").strip().splitlines()
            reason = detail[-1] if detail else "git không kiểm tra được reachability"
            raise GitExecutionError(f"{reason[:300]}", fallback.returncode)
        if fallback.stdout.strip():
            return True
    return False


def detect_rewrite(git_executable: str, repository_path: Path, last_commit: str) -> bool:
    """Phát hiện force-push/rewrite làm commit mốc không còn trong lịch sử."""
    if not _commit_exists(git_executable, repository_path, last_commit):
        return True
    return not _commit_reachable(git_executable, repository_path, last_commit)


def _write_json_atomic(path: Path, payload: dict[str, object], label: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_name(path.name + ".tmp")
    try:
        with tmp_path.open("w", encoding="utf-8", newline="\n") as f:
            json.dump(payload, f, indent=2, ensure_ascii=False)
            f.write("\n")
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp_path, path)
    except OSError as exc:
        raise OutputWriteError(f"Không ghi được {label} {path}: {exc}") from exc


def write_status(status_path: Path, payload: dict[str, object]) -> None:
    _write_json_atomic(status_path, payload, "status")


def load_incremental_state(state_path: Path) -> dict[str, Any] | None:
    """Đọc state incremental; ``None`` nếu chưa có. State hỏng là lỗi cứng."""
    if not state_path.is_file():
        return None

    try:
        with state_path.open(encoding="utf-8") as f:
            data: Any = json.load(f)
    except (OSError, json.JSONDecodeError) as exc:
        raise IncrementalStateError(f"Không đọc được state {state_path}: {exc}") from exc

    if not isinstance(data, dict):
        raise IncrementalStateError(f"State {state_path} phải là JSON object")
    if data.get("state_version") != STATE_VERSION:
        raise IncrementalStateError(
            f"State {state_path} có state_version không hỗ trợ: {data.get('state_version')!r}"
        )
    for key in ("repo_id", "bootstrap_raw", "last_commit_hash", "runs"):
        if key not in data:
            raise IncrementalStateError(f"State {state_path} thiếu trường {key!r}")
    if not isinstance(data["runs"], list):
        raise IncrementalStateError(f"State {state_path}: 'runs' phải là danh sách")
    if not isinstance(data["last_commit_hash"], str) or not data["last_commit_hash"].strip():
        raise IncrementalStateError(f"State {state_path}: 'last_commit_hash' không hợp lệ")
    return data


def write_incremental_state(state_path: Path, payload: dict[str, object]) -> None:
    _write_json_atomic(state_path, payload, "state")


def build_incremental_state(
    *,
    repo_id: str,
    bootstrap_raw: Path,
    last_commit_hash: str,
    last_commit_author_date: str | None,
    tip_hashes: list[str],
    runs: list[dict[str, object]],
    updated_at: datetime,
) -> dict[str, object]:
    return {
        "state_version": STATE_VERSION,
        "repo_id": repo_id,
        "bootstrap_raw": str(bootstrap_raw),
        "last_commit_hash": last_commit_hash,
        "last_commit_author_date": last_commit_author_date,
        "tip_hashes": tip_hashes,
        "updated_at": _iso(updated_at),
        "runs": runs,
    }


def prepare_outputs(paths: RepoPaths, overwrite_policy: str) -> None:
    """Áp dụng chính sách overwrite trước khi chạy Git."""
    candidates = [
        paths.raw_path,
        paths.partial_path,
        paths.log_path,
        paths.status_path,
        paths.state_path,
    ]
    if paths.delta_dir.exists():
        candidates.append(paths.delta_dir)

    existing = [path for path in candidates if path.exists()]
    if not existing:
        return

    listing = ", ".join(path.name for path in existing)
    if overwrite_policy == "refuse":
        raise OutputPolicyError(
            f"Đã có output cũ ({listing}) trong {paths.raw_path.parent}; "
            "dùng overwrite_policy=replace hoặc --force-full nếu muốn tạo lại"
        )

    stamp = _utc_now().strftime("%Y%m%dT%H%M%S%fZ")
    quarantine_dir = paths.raw_dir / "quarantine" / stamp
    try:
        quarantine_dir.mkdir(parents=True, exist_ok=True)
    except OSError as exc:
        raise OutputWriteError(f"Không tạo được thư mục quarantine {quarantine_dir}: {exc}") from exc
    for path in existing:
        try:
            shutil.move(str(path), str(quarantine_dir / path.name))
        except OSError as exc:
            raise OutputWriteError(f"Không chuyển được {path} vào quarantine: {exc}") from exc


def publish_file(partial_path: Path, target_path: Path) -> int:
    """Rename file đã fsync thành file đích; trả về kích thước."""
    try:
        os.replace(partial_path, target_path)
        return target_path.stat().st_size
    except OSError as exc:
        raise OutputWriteError(f"Không publish được {target_path}: {exc}") from exc


def run_git_to_file(
    argv: list[str],
    partial_path: Path,
    log_path: Path,
    *,
    stdin_text: str | None = None,
) -> int:
    """Chạy Git với stdout ghi thẳng xuống file, không qua pipe/RAM.

    ``stdin_text`` (nếu có) được ghi vào file tạm và dùng làm stdin cho Git,
    tránh giới hạn độ dài command line khi loại nhiều ref tip.
    """
    try:
        partial_path.parent.mkdir(parents=True, exist_ok=True)
        log_path.parent.mkdir(parents=True, exist_ok=True)
    except OSError as exc:
        raise OutputWriteError(f"Không tạo được thư mục output: {exc}") from exc

    stdin_handle = None
    _append_log(log_path, "start git log")
    try:
        if stdin_text is not None:
            stdin_handle = tempfile.TemporaryFile()
            stdin_handle.write(stdin_text.encode("utf-8"))
            stdin_handle.seek(0)
        with partial_path.open("wb") as out, log_path.open("ab") as err:
            proc = subprocess.Popen(
                argv,
                stdin=stdin_handle,
                stdout=out,
                stderr=err,
                shell=False,
            )
            exit_code = proc.wait()
            out.flush()
            os.fsync(out.fileno())
    except FileNotFoundError as exc:
        raise GitNotFoundError(f"Không tìm thấy Git executable: {argv[0]}") from exc
    except OSError as exc:
        raise OutputWriteError(f"Không ghi được raw log: {exc}") from exc
    finally:
        if stdin_handle is not None:
            stdin_handle.close()

    _append_log(log_path, f"git exit code {exit_code}")
    return exit_code


def _run_mode_bootstrap(
    config: ExtractorConfig,
    paths: RepoPaths,
    *,
    force_full: bool,
) -> _ModeOutcome:
    """Chạy bootstrap và trả về kết quả của lần chạy."""
    # Mốc rewrite là HEAD (nhánh mặc định), không phải commit mới nhất trên mọi nhánh:
    # force-push feature branch không nên kéo theo rebootstrap toàn repo.
    to_commit = head_commit(config.git_executable, paths.repository_path)
    if to_commit is None:
        to_commit = newest_commit(config.git_executable, paths.repository_path)
    if to_commit is None:
        raise RepositoryError(f"Repository không có commit nào: {paths.repository_path}")

    commits = count_all_commits(config.git_executable, paths.repository_path)
    prepare_outputs(paths, "replace" if force_full else config.overwrite_policy)
    _append_log(
        paths.log_path,
        f"repo={paths.repo_id} mode=bootstrap repository={paths.repository_path} raw={paths.raw_path}",
    )
    argv = build_git_command(paths.repository_path, config.git_executable)
    git_exit_code = run_git_to_file(argv, paths.partial_path, paths.log_path)
    if git_exit_code != 0:
        raise GitExecutionError(f"git log kết thúc với exit code {git_exit_code}", git_exit_code)

    raw_size = publish_file(paths.partial_path, paths.raw_path)
    author_date = commit_author_date(config.git_executable, paths.repository_path, to_commit)

    tips = all_ref_tips(config.git_executable, paths.repository_path)
    run_entry: dict[str, object] = {
        "run_id": f"bootstrap-{_utc_now().strftime('%Y%m%dT%H%M%S%fZ')}",
        "mode": "bootstrap",
        "raw_path": str(paths.raw_path),
        "from_commit": None,
        "to_commit": to_commit,
        "commits": commits,
        "raw_size_bytes": raw_size,
        "created_at": _iso(_utc_now()),
    }
    state = build_incremental_state(
        repo_id=paths.repo_id,
        bootstrap_raw=paths.raw_path,
        last_commit_hash=to_commit,
        last_commit_author_date=author_date,
        tip_hashes=tips,
        runs=[run_entry],
        updated_at=_utc_now(),
    )
    write_incremental_state(paths.state_path, state)
    _append_log(paths.log_path, f"bootstrap completed raw={paths.raw_path} bytes={raw_size}")
    return _ModeOutcome(
        state="completed",
        raw_path=paths.raw_path,
        from_commit=None,
        to_commit=to_commit,
        commits=commits,
        git_exit_code=git_exit_code,
        partial_path=paths.partial_path,
    )


def _run_mode_incremental(
    config: ExtractorConfig,
    paths: RepoPaths,
    *,
    from_commit: str | None,
) -> _ModeOutcome:
    """Chạy incremental và trả về kết quả của lần chạy."""
    state = load_incremental_state(paths.state_path)
    if state is None:
        raise IncrementalStateError(
            f"Chưa có state incremental tại {paths.state_path}; "
            "chạy --mode bootstrap trước"
        )
    if state["repo_id"] != paths.repo_id:
        raise IncrementalStateError(
            f"State {paths.state_path} thuộc repo {state['repo_id']!r}, "
            f"không khớp {paths.repo_id!r}"
        )

    bootstrap_raw = Path(str(state["bootstrap_raw"]))
    if not bootstrap_raw.is_file():
        raise IncrementalStateError(
            f"Bootstrap raw không còn tồn tại: {bootstrap_raw}; "
            "chạy --mode bootstrap --force-full để tạo lại lịch sử gốc"
        )

    last_commit = from_commit or str(state["last_commit_hash"])
    if from_commit:
        if not _commit_exists(config.git_executable, paths.repository_path, from_commit):
            raise IncrementalStateError(
                f"--from-commit {from_commit} không tồn tại trong mirror"
            )

    if detect_rewrite(config.git_executable, paths.repository_path, last_commit):
        raise RewriteDetectedError(
            f"Phát hiện force-push/rewrite: commit mốc {last_commit} không còn trong lịch sử; "
            "chạy --mode bootstrap --force-full để tạo lại raw gốc (không trộn raw cũ/mới)"
        )

    if from_commit:
        exclude_tips = [from_commit]
    else:
        stored_tips = state.get("tip_hashes")
        if isinstance(stored_tips, list) and stored_tips:
            exclude_tips = [
                tip
                for tip in stored_tips
                if isinstance(tip, str)
                and _commit_exists(config.git_executable, paths.repository_path, tip)
            ]
            if not exclude_tips:
                raise IncrementalStateError(
                    f"Không còn ref tip nào trong state {paths.state_path} tồn tại trong mirror; "
                    "chạy --mode bootstrap --force-full"
                )
            if last_commit not in exclude_tips:
                exclude_tips.append(last_commit)
        else:
            exclude_tips = [last_commit]

    commits = count_new_commits(config.git_executable, paths.repository_path, exclude_tips)
    if commits == 0:
        _append_log(paths.log_path, f"repo={paths.repo_id} mode=incremental no_new_commits")
        return _ModeOutcome(
            state="no_new_commits",
            from_commit=last_commit,
            commits=0,
        )

    to_commit = newest_new_commit(config.git_executable, paths.repository_path, exclude_tips)
    delta_path = paths.delta_dir / f"{last_commit[:12]}-{to_commit[:12]}.raw"
    partial_path = delta_path.with_name(delta_path.name + ".partial")

    _append_log(
        paths.log_path,
        f"repo={paths.repo_id} mode=incremental from={last_commit} to={to_commit} "
        f"commits={commits} raw={delta_path}",
    )
    argv = build_git_command(
        paths.repository_path,
        config.git_executable,
        exclude_tips=exclude_tips,
    )
    git_exit_code = run_git_to_file(
        argv,
        partial_path,
        paths.log_path,
        stdin_text=_exclusion_input(exclude_tips),
    )
    if git_exit_code != 0:
        raise GitExecutionError(f"git log kết thúc với exit code {git_exit_code}", git_exit_code)

    raw_size = publish_file(partial_path, delta_path)

    # Mốc rewrite luôn là HEAD (nhánh mặc định), không phải commit mới nhất của delta.
    head = head_commit(config.git_executable, paths.repository_path) or to_commit
    author_date = commit_author_date(config.git_executable, paths.repository_path, head)

    runs = list(state.get("runs") or [])
    runs.append(
        {
            "run_id": f"incremental-{_utc_now().strftime('%Y%m%dT%H%M%S%fZ')}",
            "mode": "incremental",
            "raw_path": str(delta_path),
            "from_commit": last_commit,
            "to_commit": to_commit,
            "commits": commits,
            "raw_size_bytes": raw_size,
            "created_at": _iso(_utc_now()),
        }
    )
    new_state = build_incremental_state(
        repo_id=paths.repo_id,
        bootstrap_raw=bootstrap_raw,
        last_commit_hash=head,
        last_commit_author_date=author_date,
        tip_hashes=all_ref_tips(config.git_executable, paths.repository_path),
        runs=runs,
        updated_at=_utc_now(),
    )
    write_incremental_state(paths.state_path, new_state)
    _append_log(paths.log_path, f"incremental completed raw={delta_path} bytes={raw_size}")
    return _ModeOutcome(
        state="completed",
        raw_path=delta_path,
        from_commit=last_commit,
        to_commit=to_commit,
        commits=commits,
        git_exit_code=git_exit_code,
        partial_path=partial_path,
    )


def extract_repo(
    repo: Repo,
    config: ExtractorConfig,
    *,
    mode: str = "bootstrap",
    force_full: bool = False,
    fetch: bool = True,
    from_commit: str | None = None,
) -> ExtractionResult:
    """Trích xuất một repository; không raise cho lỗi trích xuất thông thường."""
    if mode not in MODES:
        raise ConfigError(f"mode không hợp lệ: {mode!r}; chọn một trong {', '.join(MODES)}")

    paths = paths_for_repo(repo, config)
    started_at = _utc_now()
    started_monotonic = time.monotonic()

    git_exit_code: int | None = None
    raw_size: int | None = None
    error: ExtractorError | None = None
    state_name = "failed"
    selected_raw: Path | None = None
    to_commit: str | None = None
    selected_commits: int | None = None
    active_partial: Path | None = None
    effective_from: str | None = None
    effective_mode = "bootstrap" if force_full else mode

    try:
        validate_git(config.git_executable)
        ensure_mirror(repo, config, fetch=fetch)

        if effective_mode == "incremental":
            outcome = _run_mode_incremental(config, paths, from_commit=from_commit)
        else:
            outcome = _run_mode_bootstrap(config, paths, force_full=force_full)

        state_name = outcome.state
        selected_raw = outcome.raw_path
        effective_from = outcome.from_commit
        to_commit = outcome.to_commit
        selected_commits = outcome.commits
        git_exit_code = outcome.git_exit_code
        active_partial = outcome.partial_path

        if selected_raw is not None and selected_raw.is_file():
            try:
                raw_size = selected_raw.stat().st_size
            except OSError as exc:
                raise OutputWriteError(
                    f"Không đọc được kích thước {selected_raw}: {exc}"
                ) from exc
    except ExtractorError as exc:
        error = exc
        if isinstance(exc, GitExecutionError):
            git_exit_code = exc.exit_code
        state_name = "rewrite_detected" if isinstance(exc, RewriteDetectedError) else "failed"

    finished_at = _utc_now()
    duration = round(time.monotonic() - started_monotonic, 3)

    partial_exists: Path | None = None
    if active_partial is not None and active_partial.is_file():
        partial_exists = active_partial
    elif effective_mode == "bootstrap" and paths.partial_path.is_file():
        partial_exists = paths.partial_path
    elif error is not None and effective_mode == "incremental" and paths.delta_dir.is_dir():
        stale = sorted(paths.delta_dir.glob("*.partial"))
        if stale:
            partial_exists = stale[-1]

    if error is None:
        if state_name == "completed":
            _append_log(paths.log_path, f"completed raw={selected_raw} bytes={raw_size}")
        else:
            _append_log(paths.log_path, f"{state_name} repo={paths.repo_id}")
    else:
        _append_log(paths.log_path, f"failed class={error.error_class} error={error}")
        if raw_size is None and partial_exists is not None:
            try:
                raw_size = partial_exists.stat().st_size
            except OSError:
                raw_size = None

    result = ExtractionResult(
        repo_id=paths.repo_id,
        repo_name=repo.name,
        repository_path=paths.repository_path,
        mode=effective_mode,
        state=state_name,
        from_commit=effective_from,
        to_commit=to_commit,
        commits_selected=selected_commits,
        raw_path=selected_raw if state_name == "completed" else None,
        partial_path=partial_exists,
        log_path=paths.log_path,
        status_path=paths.status_path,
        git_exit_code=git_exit_code,
        raw_size_bytes=raw_size,
        duration_seconds=duration,
        error_class=None if error is None else error.error_class,
        error_message=None if error is None else str(error),
    )

    payload: dict[str, object] = {
        "repo_id": result.repo_id,
        "repo_name": result.repo_name,
        "repository_path": str(result.repository_path),
        "mode": result.mode,
        "state": result.state,
        "from_commit": result.from_commit,
        "to_commit": result.to_commit,
        "commits_selected": result.commits_selected,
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


def extract_all(
    repos: list[Repo],
    config: ExtractorConfig,
    *,
    mode: str = "bootstrap",
    force_full: bool = False,
    fetch: bool = True,
    from_commit: str | None = None,
) -> list[ExtractionResult]:
    """Trích xuất tuần tự danh sách repository đã được lọc."""
    if len(repos) != 1 and (
        config.repository_path
        or config.raw_output_path
        or config.stderr_log_path
        or from_commit
    ):
        raise ConfigError(
            "extractor.repository_path/raw_output_path/stderr_log_path và --from-commit "
            "chỉ dùng được khi chọn đúng một repository"
        )

    return [
        extract_repo(
            repo,
            config,
            mode=mode,
            force_full=force_full,
            fetch=fetch,
            from_commit=from_commit,
        )
        for repo in repos
    ]
