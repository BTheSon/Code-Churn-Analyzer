"""Parse dữ liệu ``git log --numstat`` thành bản ghi thay đổi cấp file.

Parser chỉ xử lý các dòng numstat (``added``, ``deleted``, ``path``) và gắn
commit metadata do nơi gọi truyền vào. Parser không lọc merge commit, không
loại bỏ file nhị phân, không xử lý rename và không tính ``loc_after``.
"""

from __future__ import annotations

from datetime import datetime

from .models import FileChange

BINARY_MARKER = "-"


def _parse_numstat_line(line: str) -> tuple[int, int, str, bool] | None:
    """Parse một dòng numstat.

    Trả về ``(added_lines, deleted_lines, file_path, is_binary)`` hoặc ``None``
    với dòng rỗng. File nhị phân dùng ký hiệu ``-`` cho cả hai cột và được
    biểu diễn bằng ``0`` dòng thêm/xóa cùng cờ ``is_binary=True``.
    """
    if not line.strip():
        return None

    parts = line.split("\t", 2)
    if len(parts) != 3:
        raise ValueError(f"Dòng numstat không hợp lệ: {line!r}")

    added_raw, deleted_raw, file_path = parts
    is_binary = added_raw == BINARY_MARKER and deleted_raw == BINARY_MARKER

    if is_binary:
        added_lines = 0
        deleted_lines = 0
    else:
        try:
            added_lines = int(added_raw)
            deleted_lines = int(deleted_raw)
        except ValueError as exc:
            raise ValueError(f"Dòng numstat không hợp lệ: {line!r}") from exc

        if added_lines < 0 or deleted_lines < 0:
            raise ValueError(f"Số dòng không âm trong dòng numstat: {line!r}")

    if not file_path:
        raise ValueError(f"Dòng numstat thiếu đường dẫn file: {line!r}")

    return added_lines, deleted_lines, file_path, is_binary


def parse_numstat(
    numstat: str,
    *,
    repo: str,
    commit_hash: str,
    author_name: str,
    author_email: str,
    committed_at: datetime,
) -> list[FileChange]:
    """Parse toàn bộ output numstat của một commit.

    ``numstat`` là phần thân numstat (mỗi dòng ``added<TAB>deleted<TAB>path``).
    Metadata của commit được gắn nguyên trạng vào mọi bản ghi; parser không
    quyết định ``committed_at`` lấy từ author date hay committer date.
    """
    changes: list[FileChange] = []

    for line in numstat.splitlines():
        parsed = _parse_numstat_line(line)
        if parsed is None:
            continue

        added_lines, deleted_lines, file_path, is_binary = parsed
        changes.append(
            FileChange(
                repo=repo,
                commit_hash=commit_hash,
                file_path=file_path,
                committed_at=committed_at,
                author_name=author_name,
                author_email=author_email,
                added_lines=added_lines,
                deleted_lines=deleted_lines,
                is_binary=is_binary,
            )
        )

    return changes
