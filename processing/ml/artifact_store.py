"""Quản lý model artifact trên filesystem theo DEC-19.

Cấu trúc lưu trữ:
    data/models/<model_type>/<model_version>/
        ├── artifact.json
        └── metadata.json
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Mapping, Protocol

ALLOWED_MODEL_TYPES = ("bugfix_logistic_tfidf", "risk_logistic")
REQUIRED_METADATA_FIELDS = (
    "model_type",
    "model_version",
    "trained_at",
    "feature_version",
    "features",
    "train_window",
    "threshold",
    "artifact_sha256",
)
_VERSION_PATTERN = re.compile(r"^(?P<mtype>[a-z0-9_]+)-(?P<day>\d{8})-(?P<seq>\d{3})$")


class ArtifactError(RuntimeError):
    """Lỗi đọc/ghi/kiểm tra tính toàn vẹn của model artifact."""


@dataclass(frozen=True)
class ArtifactMetadata:
    """Siêu dữ liệu chuẩn của một model artifact."""

    model_type: str
    model_version: str
    trained_at: str
    feature_version: int
    features: tuple[str, ...]
    train_window: tuple[str, str]
    threshold: float | None
    artifact_sha256: str
    extra: Mapping[str, Any]

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> "ArtifactMetadata":
        missing = [field for field in REQUIRED_METADATA_FIELDS if field not in payload]
        if missing:
            raise ArtifactError(f"metadata.json thiếu trường bắt buộc: {missing}")

        model_type = str(payload["model_type"])
        if model_type not in ALLOWED_MODEL_TYPES:
            raise ArtifactError(f"model_type không hợp lệ: {model_type!r}")

        train_window_raw = payload["train_window"]
        if not isinstance(train_window_raw, (list, tuple)) or len(train_window_raw) != 2:
            raise ArtifactError("train_window phải là danh sách 2 mốc thời gian")

        threshold_raw = payload["threshold"]
        threshold = float(threshold_raw) if threshold_raw is not None else None
        known = set(REQUIRED_METADATA_FIELDS)
        extra = {k: v for k, v in payload.items() if k not in known}
        return cls(
            model_type=model_type,
            model_version=str(payload["model_version"]),
            trained_at=str(payload["trained_at"]),
            feature_version=int(payload["feature_version"]),
            features=tuple(str(item) for item in payload["features"]),
            train_window=(str(train_window_raw[0]), str(train_window_raw[1])),
            threshold=threshold,
            artifact_sha256=str(payload["artifact_sha256"]),
            extra=extra,
        )


@dataclass(frozen=True)
class SavedArtifact:
    """Artifact đã được lưu hoặc nạp kèm metadata và đường dẫn."""

    metadata: ArtifactMetadata
    payload: Mapping[str, Any]
    directory: Path


class ModelArtifactStore(Protocol):
    """Interface trừu tượng cho kho lưu trữ model artifact."""

    def next_version(self, model_type: str, now: datetime | None = None) -> str: ...

    def save(
        self,
        model_type: str,
        artifact_payload: Mapping[str, Any],
        metadata_fields: Mapping[str, Any],
        *,
        model_version: str | None = None,
        now: datetime | None = None,
    ) -> SavedArtifact: ...

    def load(
        self,
        model_type: str,
        model_version: str = "latest",
    ) -> SavedArtifact: ...

    def list_versions(self, model_type: str) -> list[str]: ...


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _atomic_write_bytes(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_name(f"{path.name}.tmp")
    with tmp_path.open("wb") as handle:
        handle.write(data)
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(tmp_path, path)


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


class FilesystemModelArtifactStore:
    """Adapter filesystem lưu model tại data/models/<model_type>/<model_version>/."""

    def __init__(self, root: Path | str = Path("data/models")) -> None:
        self.root = Path(root)

    def _type_dir(self, model_type: str) -> Path:
        if model_type not in ALLOWED_MODEL_TYPES:
            raise ArtifactError(
                f"model_type {model_type!r} không thuộc {ALLOWED_MODEL_TYPES}"
            )
        return self.root / model_type

    def list_versions(self, model_type: str) -> list[str]:
        base = self._type_dir(model_type)
        if not base.is_dir():
            return []
        versions = [
            entry.name
            for entry in base.iterdir()
            if entry.is_dir() and not entry.name.startswith("_")
        ]
        return sorted(versions)

    def next_version(self, model_type: str, now: datetime | None = None) -> str:
        moment = (now or _utc_now()).astimezone(timezone.utc)
        day_str = moment.strftime("%Y%m%d")
        prefix = f"{model_type}-{day_str}-"
        max_seq = 0
        for version in self.list_versions(model_type):
            if version.startswith(prefix):
                suffix = version[len(prefix) :]
                if suffix.isdigit():
                    max_seq = max(max_seq, int(suffix))
        return f"{prefix}{max_seq + 1:03d}"

    def save(
        self,
        model_type: str,
        artifact_payload: Mapping[str, Any],
        metadata_fields: Mapping[str, Any],
        *,
        model_version: str | None = None,
        now: datetime | None = None,
    ) -> SavedArtifact:
        moment = (now or _utc_now()).astimezone(timezone.utc)
        version = model_version or self.next_version(model_type, now=moment)
        if not _VERSION_PATTERN.match(version):
            raise ArtifactError(
                f"model_version không đúng định dạng <model_type>-<YYYYMMDD>-<NNN>: {version!r}"
            )
        if not version.startswith(f"{model_type}-"):
            raise ArtifactError(
                f"model_version {version!r} không khớp model_type {model_type!r}"
            )

        type_dir = self._type_dir(model_type)
        target_dir = type_dir / version
        if target_dir.exists():
            raise ArtifactError(
                f"model_version {version!r} đã tồn tại và bất biến; từ chối ghi đè."
            )

        payload_copy = dict(artifact_payload)
        payload_copy["model_type"] = model_type
        payload_copy["model_version"] = version
        artifact_bytes = (
            json.dumps(payload_copy, ensure_ascii=False, indent=2, sort_keys=True)
            + "\n"
        ).encode("utf-8")
        artifact_sha = _sha256_bytes(artifact_bytes)

        meta_dict: dict[str, Any] = dict(metadata_fields)
        meta_dict["model_type"] = model_type
        meta_dict["model_version"] = version
        meta_dict.setdefault("trained_at", moment.strftime("%Y-%m-%dT%H:%M:%SZ"))
        meta_dict["artifact_sha256"] = artifact_sha
        metadata_obj = ArtifactMetadata.from_dict(meta_dict)

        metadata_bytes = (
            json.dumps(meta_dict, ensure_ascii=False, indent=2, sort_keys=True)
            + "\n"
        ).encode("utf-8")

        staging_dir = type_dir / f"_staging_{version}_{os.getpid()}"
        if staging_dir.exists():
            shutil.rmtree(staging_dir, ignore_errors=True)
        try:
            staging_dir.mkdir(parents=True, exist_ok=True)
            _atomic_write_bytes(staging_dir / "artifact.json", artifact_bytes)
            _atomic_write_bytes(staging_dir / "metadata.json", metadata_bytes)
            os.replace(str(staging_dir), str(target_dir))
        except Exception as exc:
            shutil.rmtree(staging_dir, ignore_errors=True)
            if isinstance(exc, ArtifactError):
                raise
            raise ArtifactError(f"Không thể lưu artifact {version}: {exc}") from exc

        return SavedArtifact(
            metadata=metadata_obj,
            payload=payload_copy,
            directory=target_dir,
        )

    def load(
        self,
        model_type: str,
        model_version: str = "latest",
    ) -> SavedArtifact:
        type_dir = self._type_dir(model_type)
        if model_version == "latest":
            versions = self.list_versions(model_type)
            if not versions:
                raise ArtifactError(
                    f"Không tìm thấy artifact nào cho model_type={model_type!r} tại {type_dir}"
                )
            resolved_version = versions[-1]
        else:
            resolved_version = model_version

        target_dir = type_dir / resolved_version
        artifact_path = target_dir / "artifact.json"
        metadata_path = target_dir / "metadata.json"
        if not target_dir.is_dir() or not artifact_path.is_file() or not metadata_path.is_file():
            raise ArtifactError(
                f"Artifact không đầy đủ hoặc không tồn tại: {target_dir}"
            )

        try:
            meta_raw = json.loads(metadata_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise ArtifactError(f"Không đọc được metadata.json tại {metadata_path}: {exc}") from exc

        metadata_obj = ArtifactMetadata.from_dict(meta_raw)
        if metadata_obj.model_type != model_type or metadata_obj.model_version != resolved_version:
            raise ArtifactError(
                f"Metadata không khớp thư mục: mong đợi {model_type}/{resolved_version}, "
                f"nhận {metadata_obj.model_type}/{metadata_obj.model_version}"
            )

        try:
            artifact_bytes = artifact_path.read_bytes()
        except OSError as exc:
            raise ArtifactError(f"Không đọc được artifact.json tại {artifact_path}: {exc}") from exc

        actual_sha = _sha256_bytes(artifact_bytes)
        if actual_sha != metadata_obj.artifact_sha256:
            raise ArtifactError(
                f"Checksum artifact_sha256 không khớp cho {resolved_version}: "
                f"expected={metadata_obj.artifact_sha256}, actual={actual_sha}"
            )

        try:
            payload = json.loads(artifact_bytes.decode("utf-8"))
        except json.JSONDecodeError as exc:
            raise ArtifactError(f"artifact.json không phải JSON hợp lệ: {exc}") from exc

        return SavedArtifact(
            metadata=metadata_obj,
            payload=payload,
            directory=target_dir,
        )
