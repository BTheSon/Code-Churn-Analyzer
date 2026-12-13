"""Unit test cho FilesystemModelArtifactStore (DEC-19)."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

import pytest

from processing.ml.artifact_store import ArtifactError, FilesystemModelArtifactStore


def _meta_fields(**overrides):
    base = {
        "trained_at": "2026-12-12T10:00:00Z",
        "feature_version": 1,
        "features": ["f1", "f2"],
        "train_window": ["2026-01-01T00:00:00Z", "2026-06-01T00:00:00Z"],
        "threshold": 0.5,
    }
    base.update(overrides)
    return base


def test_save_increments_version_and_loads_latest(tmp_path: Path) -> None:
    store = FilesystemModelArtifactStore(tmp_path)
    day = datetime(2026, 12, 12, 9, 0, tzinfo=timezone.utc)

    first = store.save(
        "risk_logistic",
        {"coefficients": {"f1": 1.2}, "intercept": -0.3},
        _meta_fields(),
        now=day,
    )
    second = store.save(
        "risk_logistic",
        {"coefficients": {"f1": 1.5}, "intercept": -0.1},
        _meta_fields(),
        now=day,
    )

    assert first.metadata.model_version == "risk_logistic-20261212-001"
    assert second.metadata.model_version == "risk_logistic-20261212-002"
    assert store.list_versions("risk_logistic") == [
        "risk_logistic-20261212-001",
        "risk_logistic-20261212-002",
    ]

    loaded_latest = store.load("risk_logistic", "latest")
    assert loaded_latest.metadata.model_version == "risk_logistic-20261212-002"
    assert loaded_latest.payload["intercept"] == -0.1


def test_save_refuses_overwrite_existing_version(tmp_path: Path) -> None:
    store = FilesystemModelArtifactStore(tmp_path)
    version = "bugfix_logistic_tfidf-20261212-001"
    store.save("bugfix_logistic_tfidf", {"intercept": 0.0}, _meta_fields(), model_version=version)

    with pytest.raises(ArtifactError, match="tồn tại"):
        store.save("bugfix_logistic_tfidf", {"intercept": 1.0}, _meta_fields(), model_version=version)


def test_load_detects_checksum_mismatch_and_missing_version(tmp_path: Path) -> None:
    store = FilesystemModelArtifactStore(tmp_path)
    saved = store.save("risk_logistic", {"intercept": 0.25}, _meta_fields())

    artifact_file = saved.directory / "artifact.json"
    tampered = json.loads(artifact_file.read_text(encoding="utf-8"))
    tampered["intercept"] = 9.99
    artifact_file.write_text(json.dumps(tampered), encoding="utf-8")

    with pytest.raises(ArtifactError, match="artifact_sha256"):
        store.load("risk_logistic", saved.metadata.model_version)

    with pytest.raises(ArtifactError, match="không tồn tại"):
        store.load("risk_logistic", "risk_logistic-20261212-999")
