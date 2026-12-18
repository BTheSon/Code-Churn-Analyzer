"""Cấu hình môi trường, đọc danh sách repository và tiện ích định danh."""

from __future__ import annotations

import hashlib
import os
import re
from dataclasses import dataclass
from pathlib import Path

import yaml

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_REPOS_CONFIG_PATH = PROJECT_ROOT / "config" / "repos.yaml"

_SLUG_RE = re.compile(r"[:/]([^/:]+)/([^/]+?)(?:\.git)?/?$")
_SLUG_UNSAFE_RE = re.compile(r"[^A-Za-z0-9._-]+")


@dataclass(frozen=True)
class ConfiguredRepo:
    """Metadata một repository đọc từ config/repos.yaml."""

    repo_id: str
    display_name: str
    clone_url: str
    description: str
    enabled: bool


def env_int(name: str, default: int, minimum: int = 1) -> int:
    """Đọc biến môi trường kiểu số nguyên với cận dưới."""

    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return default

    try:
        value = int(raw)
    except ValueError as exc:
        raise RuntimeError(f"{name} phải là số nguyên, nhận {raw!r}") from exc

    if value < minimum:
        raise RuntimeError(f"{name} phải >= {minimum}, nhận {value}")
    return value


def env_float(name: str, default: float) -> float:
    """Đọc biến môi trường kiểu số thực."""

    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return default

    try:
        return float(raw)
    except ValueError as exc:
        raise RuntimeError(f"{name} phải là số thực, nhận {raw!r}") from exc


def cors_origins() -> list[str]:
    """Danh sách origin được phép gọi API qua trình duyệt."""

    raw = os.getenv("API_CORS_ORIGINS")
    if raw is None or not raw.strip():
        return ["http://localhost:5173", "http://127.0.0.1:5173"]
    return [item.strip() for item in raw.split(",") if item.strip()]


def repos_config_path() -> Path:
    """Đường dẫn tới file cấu hình danh sách repository."""

    raw = os.getenv("REPOS_CONFIG_PATH")
    if raw and raw.strip():
        path = Path(raw.strip())
        if not path.is_absolute():
            return (PROJECT_ROOT / path).resolve()
        return path
    return DEFAULT_REPOS_CONFIG_PATH


def derive_repo_id(name: str, clone_url: str) -> str:
    """Sinh ``repo_id`` chuẩn ``owner_name`` (DEC-05) từ clone_url hoặc name."""

    match = _SLUG_RE.search(clone_url or "")
    if match:
        owner, repo_name = match.group(1), match.group(2)
        candidate = f"{owner}_{repo_name}"
    else:
        candidate = name

    slug = _SLUG_UNSAFE_RE.sub("_", candidate or "").strip("._-")
    return slug or "repo"


def load_configured_repos(path: Path | None = None) -> list[ConfiguredRepo]:
    """Đọc danh sách repository từ YAML; trả rỗng nếu file chưa tồn tại."""

    target = path or repos_config_path()
    if not target.is_file():
        return []

    with target.open(encoding="utf-8") as handle:
        data = yaml.safe_load(handle)

    if not isinstance(data, dict):
        return []

    items = data.get("repositories")
    if not isinstance(items, list):
        return []

    repos: list[ConfiguredRepo] = []
    for entry in items:
        if not isinstance(entry, dict):
            continue
        name = str(entry.get("name") or "").strip()
        clone_url = str(entry.get("clone_url") or "").strip()
        if not name and not clone_url:
            continue
        repo_id = derive_repo_id(name, clone_url)
        repos.append(
            ConfiguredRepo(
                repo_id=repo_id,
                display_name=name or repo_id,
                clone_url=clone_url,
                description=str(entry.get("description") or "").strip(),
                enabled=bool(entry.get("enabled", True)),
            )
        )
    return repos


def opaque_author_id(author_email: str) -> str:
    """Sinh mã định danh ẩn danh ổn định từ email tác giả, không lộ email."""

    normalized = (author_email or "").strip().lower()
    digest = hashlib.sha256(normalized.encode("utf-8")).hexdigest()[:12]
    return f"author-{digest}"
