"""Fixture dùng chung cho test ingestion."""

from __future__ import annotations

from pathlib import Path

import pytest

from ingestion.config import ExtractorConfig
from ingestion.scripts.clone_repos import Repo
from support import init_source, make_mirror


@pytest.fixture
def source_repo(tmp_path: Path):
    return init_source(tmp_path / "source")


@pytest.fixture
def mirror(source_repo, tmp_path: Path) -> Path:
    return make_mirror(source_repo.path, tmp_path / "mirror.git")


@pytest.fixture
def repo(mirror: Path) -> Repo:
    return Repo(
        name="fixture",
        clone_url="https://example.com/acme/fixture.git",
        local_path=str(mirror),
        target=mirror,
        enabled=True,
        description="fixture",
    )


@pytest.fixture
def config(tmp_path: Path) -> ExtractorConfig:
    return ExtractorConfig(
        git_executable="git",
        raw_root=tmp_path / "raw",
        overwrite_policy="refuse",
    )
