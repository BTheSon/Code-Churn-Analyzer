"""Test chế độ bootstrap/incremental của extractor."""

from __future__ import annotations

import json
import subprocess
from pathlib import Path

import pytest

from ingestion.config import ExtractorConfig, paths_for_repo
from ingestion.extractor import (
    build_git_command,
    extract_all,
    extract_repo,
)
from ingestion.scripts import extract_commits
from ingestion.scripts.clone_repos import ConfigError, Repo
from ingestion.scripts.extract_commits import main as cli_main
from ingestion.scripts.extract_commits import parse_args

COMMIT_MARKER = b"--COMMIT--"


def read_json(path: Path) -> dict:
    with path.open(encoding="utf-8") as f:
        return json.load(f)


def commit_markers(raw_path: Path) -> int:
    return raw_path.read_bytes().count(COMMIT_MARKER)


def test_bootstrap_writes_raw_status_and_state(source_repo, repo, config):
    source_repo.commit("one")
    head = source_repo.commit("two")

    result = extract_repo(repo, config, fetch=True)
    paths = paths_for_repo(repo, config)

    assert result.state == "completed"
    assert result.mode == "bootstrap"
    assert result.commits_selected == 2
    assert result.to_commit == head
    assert result.raw_path == paths.raw_path
    assert commit_markers(paths.raw_path) == 2

    status = read_json(paths.status_path)
    assert status["state"] == "completed"
    assert status["mode"] == "bootstrap"
    assert status["to_commit"] == head
    assert status["raw_path"] == str(paths.raw_path)

    state = read_json(paths.state_path)
    assert state["last_commit_hash"] == head
    assert state["bootstrap_raw"] == str(paths.raw_path)
    assert head in state["tip_hashes"]
    assert len(state["runs"]) == 1
    assert state["runs"][0]["mode"] == "bootstrap"


def test_bootstrap_raw_matches_direct_git_log(source_repo, repo, config, tmp_path):
    source_repo.commit("one")
    source_repo.commit("two")

    result = extract_repo(repo, config, fetch=True)
    paths = paths_for_repo(repo, config)

    direct = tmp_path / "direct.raw"
    argv = build_git_command(paths.repository_path, "git")
    with direct.open("wb") as out:
        subprocess.run(argv, stdout=out, check=True, shell=False)

    assert result.raw_path == paths.raw_path
    assert paths.raw_path.read_bytes() == direct.read_bytes()


def test_incremental_extracts_only_new_commits(source_repo, repo, config):
    first = source_repo.commit("one")
    extract_repo(repo, config, fetch=True)
    paths = paths_for_repo(repo, config)
    raw_before = paths.raw_path.read_bytes()

    new_heads = [source_repo.commit(f"new-{index}") for index in range(3)]

    result = extract_repo(repo, config, mode="incremental", fetch=True)

    assert result.state == "completed"
    assert result.mode == "incremental"
    assert result.from_commit == first
    assert result.to_commit == new_heads[-1]
    assert result.commits_selected == 3
    assert result.raw_path is not None
    assert result.raw_path.parent == paths.delta_dir
    assert commit_markers(result.raw_path) == 3

    # Bootstrap raw và danh tính parser không bị đụng tới.
    assert paths.raw_path.read_bytes() == raw_before

    state = read_json(paths.state_path)
    assert state["last_commit_hash"] == new_heads[-1]
    assert state["bootstrap_raw"] == str(paths.raw_path)
    assert [run["mode"] for run in state["runs"]] == ["bootstrap", "incremental"]
    assert state["runs"][1]["raw_path"] == str(result.raw_path)


def test_incremental_tracks_all_branch_tips(source_repo, repo, config):
    source_repo.commit("base")
    source_repo.switch("side", create=True)
    source_repo.commit("side-1")
    source_repo.switch("main")
    source_repo.commit("main-1")

    extract_repo(repo, config, fetch=True)
    paths = paths_for_repo(repo, config)

    main_head = source_repo.commit("main-2")
    source_repo.switch("side")
    source_repo.commit("side-2")

    result = extract_repo(repo, config, mode="incremental", fetch=True)

    # Không được phát lại commit của nhánh không chứa commit mốc.
    assert result.state == "completed"
    assert result.commits_selected == 2
    assert commit_markers(result.raw_path) == 2

    state = read_json(paths.state_path)
    assert state["last_commit_hash"] == main_head
    assert len(state["tip_hashes"]) == 2

    again = extract_repo(repo, config, mode="incremental", fetch=True)
    assert again.state == "no_new_commits"


def test_feature_branch_force_push_does_not_force_rebootstrap(source_repo, repo, config):
    source_repo.commit("base")
    source_repo.switch("feature", create=True)
    source_repo.commit("feature-1")
    source_repo.switch("main")
    source_repo.commit("main-1")

    extract_repo(repo, config, fetch=True)

    # Force-push nhánh feature: mốc rewrite (HEAD main) vẫn còn, nên không rebootstrap.
    source_repo.switch("feature")
    source_repo.reset_hard("HEAD~1")
    source_repo.commit("feature-2")
    source_repo.switch("main")

    result = extract_repo(repo, config, mode="incremental", fetch=True)

    assert result.state == "completed"
    assert result.commits_selected == 1
    assert commit_markers(result.raw_path) == 1


def test_incremental_without_new_commits_creates_no_raw(source_repo, repo, config):
    source_repo.commit("one")
    extract_repo(repo, config, fetch=True)
    paths = paths_for_repo(repo, config)
    state_before = read_json(paths.state_path)

    result = extract_repo(repo, config, mode="incremental", fetch=True)

    assert result.state == "no_new_commits"
    assert result.ok is True
    assert result.raw_path is None
    assert result.commits_selected == 0
    assert not paths.delta_dir.exists() or not any(paths.delta_dir.iterdir())

    status = read_json(paths.status_path)
    assert status["state"] == "no_new_commits"
    assert status["raw_path"] is None

    state_after = read_json(paths.state_path)
    assert state_after["last_commit_hash"] == state_before["last_commit_hash"]


def test_rewrite_is_detected_and_requires_force_full(source_repo, repo, config):
    source_repo.commit("one")
    source_repo.commit("two")
    extract_repo(repo, config, fetch=True)
    paths = paths_for_repo(repo, config)

    # Rewrite lịch sử: bỏ commit cuối rồi tạo commit mới.
    source_repo.reset_hard("HEAD~1")
    new_head = source_repo.commit("replacement")

    result = extract_repo(repo, config, mode="incremental", fetch=True)

    assert result.state == "rewrite_detected"
    assert result.ok is False
    assert result.error_class == "RewriteDetected"
    assert result.raw_path is None
    assert not paths.delta_dir.exists() or not any(paths.delta_dir.iterdir())

    status = read_json(paths.status_path)
    assert status["state"] == "rewrite_detected"

    # --force-full: quarantine raw/state cũ rồi bootstrap lại.
    full = extract_repo(repo, config, mode="incremental", force_full=True, fetch=True)

    assert full.state == "completed"
    assert full.raw_path == paths.raw_path
    assert full.to_commit == new_head
    assert commit_markers(paths.raw_path) == 2

    state = read_json(paths.state_path)
    assert state["last_commit_hash"] == new_head
    assert len(state["runs"]) == 1

    quarantined = list((paths.raw_dir / "quarantine").rglob("history.raw"))
    assert quarantined, "raw cũ phải được chuyển vào quarantine, không bị xóa"


def test_incremental_requires_state(source_repo, repo, config):
    source_repo.commit("one")
    extract_repo(repo, config, fetch=True)
    paths = paths_for_repo(repo, config)
    paths.state_path.unlink()

    result = extract_repo(repo, config, mode="incremental", fetch=True)

    assert result.state == "failed"
    assert result.error_class == "IncrementalStateError"
    assert paths.raw_path.is_file()


def test_incremental_from_commit_override(source_repo, repo, config):
    first = source_repo.commit("one")
    source_repo.commit("two")
    extract_repo(repo, config, fetch=True)
    source_repo.commit("three")

    result = extract_repo(
        repo,
        config,
        mode="incremental",
        fetch=True,
        from_commit=first,
    )

    assert result.state == "completed"
    assert result.from_commit == first
    assert result.commits_selected == 2
    assert commit_markers(result.raw_path) == 2


def test_bootstrap_clones_missing_mirror(source_repo, tmp_path):
    source_repo.commit("one")
    target = tmp_path / "cloned.git"
    cloned = Repo(
        name="cloned",
        clone_url=str(source_repo.path),
        local_path=str(target),
        target=target,
        enabled=True,
        description="clone fixture",
    )
    config = ExtractorConfig(
        git_executable="git",
        raw_root=tmp_path / "raw",
        overwrite_policy="refuse",
    )

    result = extract_repo(cloned, config, fetch=True)

    assert result.state == "completed"
    assert target.is_dir()
    assert result.to_commit == source_repo.head()


def test_one_repo_failure_does_not_block_others(source_repo, repo, config, tmp_path):
    source_repo.commit("one")
    extract_repo(repo, config, fetch=True)

    broken_target = tmp_path / "missing.git"
    broken = Repo(
        name="broken",
        clone_url="https://example.com/acme/broken.git",
        local_path=str(broken_target),
        target=broken_target,
        enabled=True,
        description="missing mirror",
    )

    results = extract_all([repo, broken], config, mode="incremental", fetch=False)

    assert results[0].repo_id != results[1].repo_id
    assert results[0].state == "no_new_commits"
    assert results[1].state == "failed"
    assert results[1].error_class == "RepositoryError"


def test_build_git_command_uses_stdin_only_for_incremental(tmp_path):
    bootstrap_argv = build_git_command(tmp_path, "git")
    incremental_argv = build_git_command(tmp_path, "git", exclude_tips=["abc123"])

    assert "--stdin" not in bootstrap_argv
    assert incremental_argv[-1] == "--stdin"


def test_extract_all_rejects_from_commit_with_multiple_repos(repo, config, tmp_path):
    other_target = tmp_path / "other.git"
    other = Repo(
        name="other",
        clone_url="https://example.com/acme/other.git",
        local_path=str(other_target),
        target=other_target,
        enabled=True,
        description="other",
    )

    with pytest.raises(ConfigError):
        extract_all([repo, other], config, fetch=False, from_commit="abc123")


def test_cli_default_mode_is_bootstrap():
    assert parse_args([]).mode == "bootstrap"
    assert parse_args(["--mode", "incremental"]).mode == "incremental"


def test_cli_rejects_from_commit_on_bootstrap():
    assert cli_main(["--mode", "bootstrap", "--from-commit", "abc123"]) == 2
    assert cli_main(["--mode", "incremental", "--force-full", "--from-commit", "abc123"]) == 2


def test_cli_returns_1_when_a_repo_fails(monkeypatch, tmp_path):
    repo = Repo(
        name="fixture",
        clone_url="https://example.com/acme/fixture.git",
        local_path=str(tmp_path / "mirror.git"),
        target=tmp_path / "mirror.git",
        enabled=True,
        description="fixture",
    )
    config = ExtractorConfig(
        git_executable="git",
        raw_root=tmp_path / "raw",
        overwrite_policy="refuse",
    )

    class FakeResult:
        ok = False
        state = "failed"
        error_class = "RepositoryError"
        error_message = "boom"
        duration_seconds = 0.0
        repo_id = "acme_fixture"
        mode = "bootstrap"

    monkeypatch.setattr(extract_commits, "load_config", lambda _path: ([repo], 0))
    monkeypatch.setattr(
        extract_commits, "load_extractor_config", lambda *_args, **_kwargs: config
    )
    monkeypatch.setattr(
        extract_commits, "extract_all", lambda *_args, **_kwargs: [FakeResult()]
    )

    assert cli_main(["--repo", "fixture"]) == 1
