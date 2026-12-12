"""Bộ lọc repo/tuần dùng chung cho manifest và CLI."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date

from .errors import SyncConfigError


@dataclass(frozen=True)
class Filters:
    """Lọc dữ liệu nguồn theo repo và khoảng tuần (thứ Hai)."""

    repos: tuple[str, ...] = ()
    week_from: date | None = None
    week_to: date | None = None

    def merge(self, other: "Filters") -> "Filters":
        repos: tuple[str, ...]
        if self.repos and other.repos:
            common = tuple(sorted(set(self.repos) & set(other.repos)))
            if not common:
                raise SyncConfigError("Bộ lọc repo của manifest và CLI không giao nhau")
            repos = common
        else:
            repos = self.repos or other.repos

        week_from = max(filter(None, (self.week_from, other.week_from)), default=None)
        week_to = min(filter(None, (self.week_to, other.week_to)), default=None)
        if week_from and week_to and week_from > week_to:
            raise SyncConfigError(
                f"Khoảng tuần không hợp lệ: from {week_from} > to {week_to}"
            )
        return Filters(repos=repos, week_from=week_from, week_to=week_to)

    def allows_repo(self, repo: str) -> bool:
        return not self.repos or repo in self.repos

    def allows_week(self, week: date) -> bool:
        if self.week_from and week < self.week_from:
            return False
        if self.week_to and week > self.week_to:
            return False
        return True

    def describe(self) -> str:
        parts: list[str] = []
        parts.append("repos=" + (",".join(self.repos) if self.repos else "all"))
        parts.append("from=" + (self.week_from.isoformat() if self.week_from else "-"))
        parts.append("to=" + (self.week_to.isoformat() if self.week_to else "-"))
        return " ".join(parts)
