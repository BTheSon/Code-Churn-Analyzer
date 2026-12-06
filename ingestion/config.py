"""Cấu hình pipeline ingestion cho bước trích xuất raw Git log.

Cấu hình dùng chung ``config/repos.yaml`` với ``clone_repos.py``: phần
``repositories`` giữ nguyên, thêm section ``extractor`` (Python đọc) và
``parser`` (Rust parser đọc).
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

from .scripts.clone_repos import PROJECT_ROOT, ConfigError, Repo

DEFAULT_CONFIG_PATH = PROJECT_ROOT / "config" / "repos.yaml"
DEFAULT_GIT_EXECUTABLE = "git"
DEFAULT_RAW_ROOT = Path("data") / "raw"
OVERWRITE_POLICIES = ("refuse", "replace")

_SLUG_RE = re.compile(r"[:/]([^/:]+)/([^/]+?)(?:\.git)?/?$")
_SLUG_UNSAFE_RE = re.compile(r"[^A-Za-z0-9._-]+")


@dataclass(frozen=True)
class ExtractorConfig:
    git_executable: str
    raw_root: Path
    overwrite_policy: str
    repository_path: Path | None = None
    raw_output_path: Path | None = None
    stderr_log_path: Path | None = None


@dataclass(frozen=True)
class RepoPaths:
    repo_id: str
    repository_path: Path
    raw_dir: Path
    raw_path: Path
    partial_path: Path
    log_path: Path
    status_path: Path
    state_path: Path
    delta_dir: Path


def repo_id_for(name: str, clone_url: str) -> str:
    """Sinh ``repo_id`` ổn định dạng ``owner_name`` cho thư mục raw và partition."""
    match = _SLUG_RE.search(clone_url or "")
    if match:
        owner, repo_name = match.group(1), match.group(2)
        candidate = f"{owner}_{repo_name}"
    else:
        candidate = name

    slug = _SLUG_UNSAFE_RE.sub("_", candidate).strip("._-")
    return slug or "repo"


def resolve_path(value: str) -> Path:
    path = Path(value)
    if not path.is_absolute():
        path = PROJECT_ROOT / path
    return path.resolve()


def _read_extractor_section(config_path: Path) -> dict[str, Any]:
    if not config_path.is_file():
        raise ConfigError(f"Không tìm thấy file cấu hình: {config_path}")

    try:
        with config_path.open(encoding="utf-8") as f:
            data: Any = yaml.safe_load(f)
    except yaml.YAMLError as exc:
        raise ConfigError(f"YAML không hợp lệ trong {config_path}: {exc}") from exc

    if not isinstance(data, dict):
        raise ConfigError("Cấu hình phải là mapping ở cấp cao nhất")

    section = data.get("extractor")
    if section is None:
        return {}
    if not isinstance(section, dict):
        raise ConfigError("Khóa 'extractor' phải là mapping")
    return section


def load_extractor_config(
    config_path: Path = DEFAULT_CONFIG_PATH,
    *,
    git_executable: str | None = None,
    raw_root: Path | None = None,
    overwrite_policy: str | None = None,
) -> ExtractorConfig:
    section = _read_extractor_section(Path(config_path))

    configured_git = section.get("git_executable", DEFAULT_GIT_EXECUTABLE)
    if not isinstance(configured_git, str) or not configured_git.strip():
        raise ConfigError("extractor.git_executable phải là chuỗi không rỗng")
    git = git_executable or configured_git.strip()

    configured_raw_root = section.get("raw_root", str(DEFAULT_RAW_ROOT))
    if not isinstance(configured_raw_root, str) or not configured_raw_root.strip():
        raise ConfigError("extractor.raw_root phải là chuỗi không rỗng")
    raw = resolve_path(str(raw_root)) if raw_root is not None else resolve_path(configured_raw_root.strip())

    configured_policy = section.get("overwrite_policy", "refuse")
    if not isinstance(configured_policy, str):
        raise ConfigError("extractor.overwrite_policy phải là chuỗi")
    policy = overwrite_policy or configured_policy.strip()
    if policy not in OVERWRITE_POLICIES:
        allowed = ", ".join(OVERWRITE_POLICIES)
        raise ConfigError(f"extractor.overwrite_policy phải là một trong: {allowed}")

    repository_path = _optional_path(section.get("repository_path"), "extractor.repository_path")
    raw_output_path = _optional_path(section.get("raw_output_path"), "extractor.raw_output_path")
    stderr_log_path = _optional_path(section.get("stderr_log_path"), "extractor.stderr_log_path")

    return ExtractorConfig(
        git_executable=git,
        raw_root=raw,
        overwrite_policy=policy,
        repository_path=repository_path,
        raw_output_path=raw_output_path,
        stderr_log_path=stderr_log_path,
    )


def _optional_path(value: Any, label: str) -> Path | None:
    if value is None:
        return None
    if not isinstance(value, str) or not value.strip():
        raise ConfigError(f"{label} phải là chuỗi không rỗng hoặc null")
    return resolve_path(value.strip())


def paths_for_repo(repo: Repo, config: ExtractorConfig) -> RepoPaths:
    repo_id = repo_id_for(repo.name, repo.clone_url)
    raw_dir = config.raw_root / repo_id
    raw_path = config.raw_output_path or (raw_dir / "history.raw")
    return RepoPaths(
        repo_id=repo_id,
        repository_path=config.repository_path or repo.target,
        raw_dir=raw_dir,
        raw_path=raw_path,
        partial_path=raw_path.with_name(raw_path.name + ".partial"),
        log_path=config.stderr_log_path or (raw_dir / "extractor.log"),
        status_path=raw_path.parent / "extractor.status.json",
        state_path=raw_path.parent / "extractor.state.json",
        delta_dir=raw_path.parent / "deltas",
    )
