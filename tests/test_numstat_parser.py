"""Kiểm thử parser ``git log --numstat`` cho DS-A02."""

from __future__ import annotations

import sys
from datetime import datetime, timezone
from pathlib import Path

# Cho phép chạy ``pytest tests/test_numstat_parser.py`` từ thư mục gốc dự án.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from ingestion.models import FileChange
from ingestion.numstat_parser import parse_numstat

NUMSTAT_SAMPLE = """\
10\t2\tsrc/a.py
0\t5\tsrc/b.py
-\t-\timg/logo.png
"""

COMMIT_METADATA = {
    "repo": "owner/name",
    "commit_hash": "0123456789abcdef0123456789abcdef01234567",
    "author_name": "Nguyen Van A",
    "author_email": "a@example.com",
    "committed_at": datetime(2026, 11, 19, 10, 30, tzinfo=timezone.utc),
}


def _parse_sample() -> list[FileChange]:
    return parse_numstat(NUMSTAT_SAMPLE, **COMMIT_METADATA)


def test_numstat_parses_added_and_deleted_lines() -> None:
    changes = {change.file_path: change for change in _parse_sample()}

    assert changes["src/a.py"].added_lines == 10
    assert changes["src/a.py"].deleted_lines == 2
    assert changes["src/a.py"].is_binary is False

    assert changes["src/b.py"].added_lines == 0
    assert changes["src/b.py"].deleted_lines == 5
    assert changes["src/b.py"].is_binary is False


def test_numstat_marks_binary_file_with_zero_lines() -> None:
    changes = {change.file_path: change for change in _parse_sample()}

    binary = changes["img/logo.png"]
    assert binary.added_lines == 0
    assert binary.deleted_lines == 0
    assert binary.is_binary is True


def test_all_records_carry_commit_metadata() -> None:
    changes = _parse_sample()

    assert len(changes) == 3
    for change in changes:
        assert change.repo == COMMIT_METADATA["repo"]
        assert change.commit_hash == COMMIT_METADATA["commit_hash"]
        assert change.author_name == COMMIT_METADATA["author_name"]
        assert change.author_email == COMMIT_METADATA["author_email"]
        assert change.committed_at == COMMIT_METADATA["committed_at"]
