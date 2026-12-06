"""Tiện ích tạo Git fixture thật cho test extractor."""

from __future__ import annotations

import os
import subprocess
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path

BASE_TIME = datetime(2024, 1, 1, tzinfo=timezone.utc)


def run_git(
    args: list[str],
    cwd: Path,
    *,
    env: dict[str, str] | None = None,
) -> subprocess.CompletedProcess[str]:
    full_env = os.environ.copy()
    if env:
        full_env.update(env)
    return subprocess.run(
        ["git", *args],
        cwd=str(cwd),
        env=full_env,
        check=True,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
    )


def init_source(path: Path) -> "SourceRepo":
    path.mkdir(parents=True, exist_ok=True)
    run_git(["init", "-q", "-b", "main"], path)
    run_git(["config", "user.name", "Fixture"], path)
    run_git(["config", "user.email", "fixture@example.com"], path)
    return SourceRepo(path=path)


@dataclass
class SourceRepo:
    path: Path
    counter: int = field(default=0)

    def commit(self, message: str = "change") -> str:
        self.counter += 1
        filename = f"file-{self.counter}.txt"
        target = self.path / filename
        target.write_text(f"{message}\n", encoding="utf-8")
        return self.commit_files([filename], message)

    def commit_files(self, filenames: list[str], message: str) -> str:
        self.counter += 1
        moment = BASE_TIME + timedelta(minutes=self.counter)
        stamp = moment.strftime("%Y-%m-%dT%H:%M:%S+00:00")
        run_git(["add", *filenames], self.path)
        run_git(
            ["commit", "-q", "-m", message],
            self.path,
            env={"GIT_AUTHOR_DATE": stamp, "GIT_COMMITTER_DATE": stamp},
        )
        return self.head()

    def head(self) -> str:
        return run_git(["rev-parse", "HEAD"], self.path).stdout.strip()

    def reset_hard(self, revision: str) -> None:
        run_git(["reset", "--hard", revision], self.path)

    def switch(self, branch: str, *, create: bool = False) -> None:
        args = ["checkout", "-q"]
        if create:
            args.append("-b")
        args.append(branch)
        run_git(args, self.path)


def make_mirror(source: Path, target: Path) -> Path:
    target.parent.mkdir(parents=True, exist_ok=True)
    run_git(["clone", "--mirror", str(source), str(target)], target.parent)
    return target
