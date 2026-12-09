"""Dựng envelope và payload Kafka theo kafka-event-contract.md (DEC-17)."""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from typing import Any, Mapping

from .errors import FeedError

SCHEMA_VERSION = 1


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def to_utc_datetime(value: Any, field: str) -> datetime:
    if isinstance(value, datetime):
        moment = value
    else:
        text = str(value).strip()
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        try:
            moment = datetime.fromisoformat(text)
        except ValueError as exc:
            raise FeedError(f"{field} không phải thời gian hợp lệ: {value!r}") from exc
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    return moment.astimezone(timezone.utc)


def iso_seconds(value: Any, field: str) -> str:
    return to_utc_datetime(value, field).strftime("%Y-%m-%dT%H:%M:%SZ")


def iso_millis(value: Any, field: str) -> str:
    moment = to_utc_datetime(value, field)
    return moment.strftime("%Y-%m-%dT%H:%M:%S.") + f"{moment.microsecond // 1000:03d}Z"


def event_id_commit(repo_id: str, commit_hash: str) -> str:
    digest = hashlib.sha256(f"{repo_id}:{commit_hash}:commit".encode("utf-8")).hexdigest()
    return f"sha256:{digest}"


def event_id_file_change(repo_id: str, commit_hash: str, file_path: str) -> str:
    digest = hashlib.sha256(
        f"{repo_id}:{commit_hash}:{file_path}".encode("utf-8")
    ).hexdigest()
    return f"sha256:{digest}"


def _text(row: Mapping[str, Any], field: str, event_type: str) -> str:
    value = row.get(field)
    if value is None:
        raise FeedError(f"{event_type} thiếu trường {field}")
    return str(value)


def _optional_int(row: Mapping[str, Any], field: str, event_type: str) -> int | None:
    value = row.get(field)
    if value is None:
        return None
    try:
        return int(value)
    except (TypeError, ValueError) as exc:
        raise FeedError(f"{event_type}.{field} phải là số nguyên") from exc


def _optional_bool(row: Mapping[str, Any], field: str, event_type: str) -> bool | None:
    value = row.get(field)
    if value is None:
        return None
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)) and value in (0, 1):
        return bool(value)
    raise FeedError(f"{event_type}.{field} phải là boolean")


def _check_schema_version(row: Mapping[str, Any], event_type: str) -> None:
    version = row.get("schema_version")
    if version is None:
        raise FeedError(f"{event_type} thiếu schema_version")
    if int(version) != SCHEMA_VERSION:
        raise FeedError(
            f"{event_type} schema_version {version} chưa hỗ trợ (hiện {SCHEMA_VERSION})"
        )


def _envelope(event_type: str, event_id: str, produced_at: Any, repo_id: str, payload: dict) -> dict:
    return {
        "event_type": event_type,
        "event_id": event_id,
        "schema_version": SCHEMA_VERSION,
        "produced_at": iso_millis(produced_at, "produced_at"),
        "repo_id": repo_id,
        "payload": payload,
    }


def build_commit_event(commit: Mapping[str, Any], produced_at: Any = None) -> dict:
    repo_id = _text(commit, "repo_id", "commit")
    commit_hash = _text(commit, "commit_hash", "commit")
    _check_schema_version(commit, "commit")

    parents = commit.get("parent_hashes")
    if parents is None:
        parents = []
    if not isinstance(parents, (list, tuple)):
        raise FeedError("commit.parent_hashes phải là danh sách")
    parent_hashes = [str(item) for item in parents]

    payload = {
        "commit_hash": commit_hash,
        "parent_hashes": parent_hashes,
        "committed_at": iso_seconds(commit.get("committed_at"), "committed_at"),
        "author_name": str(commit.get("author_name") or ""),
        "author_email": str(commit.get("author_email") or ""),
        "subject": str(commit.get("subject") or ""),
        "body": str(commit.get("body") or ""),
    }
    return _envelope(
        "commit",
        event_id_commit(repo_id, commit_hash),
        produced_at or utc_now(),
        repo_id,
        payload,
    )


def build_file_change_event(change: Mapping[str, Any], produced_at: Any = None) -> dict:
    event_type = "file_change"
    repo_id = _text(change, "repo_id", event_type)
    commit_hash = _text(change, "commit_hash", event_type)
    file_path = _text(change, "file_path", event_type)
    if not file_path.strip():
        raise FeedError("file_change.file_path không được rỗng")
    _check_schema_version(change, event_type)

    added = _optional_int(change, "added_lines", event_type)
    deleted = _optional_int(change, "deleted_lines", event_type)
    if (added is None) != (deleted is None):
        raise FeedError(
            f"file_change {file_path}: added_lines/deleted_lines phải cùng NULL hoặc cùng số"
        )
    loc_confident = _optional_bool(change, "loc_confident", event_type)
    if loc_confident is None:
        loc_confident = True
    churn_type = change.get("churn_type")
    churn_type = None if churn_type is None else str(churn_type)

    payload = {
        "commit_hash": commit_hash,
        "file_path": file_path,
        "committed_at": iso_seconds(change.get("committed_at"), "committed_at"),
        "author_name": str(change.get("author_name") or ""),
        "author_email": str(change.get("author_email") or ""),
        "added_lines": added,
        "deleted_lines": deleted,
        "loc_after": _optional_int(change, "loc_after", event_type),
        "loc_confident": loc_confident,
        "is_bugfix": _optional_bool(change, "is_bugfix", event_type),
        "churn_type": churn_type,
    }
    return _envelope(
        event_type,
        event_id_file_change(repo_id, commit_hash, file_path),
        produced_at or utc_now(),
        repo_id,
        payload,
    )


def encode_event(event: Mapping[str, Any]) -> bytes:
    try:
        return json.dumps(
            event, ensure_ascii=False, separators=(",", ":"), allow_nan=False
        ).encode("utf-8")
    except (TypeError, ValueError) as exc:
        raise FeedError(f"Không serialize được event: {exc}") from exc