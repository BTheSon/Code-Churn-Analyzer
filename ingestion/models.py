"""Các kiểu dữ liệu dùng chung trong module ingestion.

DS-A02 chỉ định nghĩa bản ghi thay đổi cấp file. Các trường canonical bám
theo Bảng 2.11 trong tài liệu thiết kế; ``is_binary`` là metadata trung gian
để bước xử lý sau (DS-A04) nhận biết và loại bỏ file nhị phân.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime


@dataclass(frozen=True)
class FileChange:
    """Một file bị thay đổi trong một commit.

    Mỗi bản ghi tương ứng với một dòng numstat của commit đó.
    """

    repo: str
    commit_hash: str
    file_path: str
    committed_at: datetime
    author_name: str
    author_email: str
    added_lines: int
    deleted_lines: int
    is_binary: bool = False
