"""Điều phối đọc normalized feed -> gửi event Kafka."""

from __future__ import annotations

import logging
import time
from dataclasses import asdict, dataclass
from datetime import datetime
from pathlib import Path
from typing import Callable, Iterable

from .config import ProducerConfig
from .errors import ConfigError
from .events import (
    build_commit_event,
    build_file_change_event,
    encode_event,
    utc_now,
)
from .feed import FeedStats, iter_sessions
from .transport import EventTransport

LOGGER = logging.getLogger(__name__)


@dataclass(frozen=True)
class RunSummary:
    topic: str
    dry_run: bool
    repos: int
    weeks: int
    commits: int
    file_changes: int
    events: int
    skipped_commits: int
    duration_s: float
    sample_event: dict | None = None

    def as_dict(self) -> dict:
        return asdict(self)


def run(
    root: Path,
    repo_ids: Iterable[str] | None,
    config: ProducerConfig,
    transport: EventTransport | None = None,
    dry_run: bool = False,
    clock: Callable[[], datetime] = utc_now,
    logger: logging.Logger | None = None,
    progress_every: int = 1000,
) -> RunSummary:
    """Phát commit event trước các file-change event của cùng commit."""

    if not dry_run and transport is None:
        raise ConfigError("Thiếu transport Kafka (hoặc dùng --dry-run)")

    log = logger or LOGGER
    stats = FeedStats()
    events = 0
    sample_event: dict | None = None
    started = time.monotonic()

    for session in iter_sessions(root, repo_ids, stats):
        produced_at = clock()
        commit_event = build_commit_event(session.commit, produced_at)
        if sample_event is None:
            sample_event = commit_event
        commit_bytes = encode_event(commit_event)
        if not dry_run:
            transport.send(config.topic, session.repo_id, commit_bytes, commit_event["event_id"])
        events += 1

        for change in session.changes:
            event = build_file_change_event(change, produced_at)
            if not dry_run:
                transport.send(
                    config.topic, session.repo_id, encode_event(event), event["event_id"]
                )
            events += 1

        if progress_every > 0 and stats.commits % progress_every == 0:
            log.info(
                "Tiến độ: repo=%s commits=%s file_changes=%s events=%s",
                session.repo_id,
                stats.commits,
                stats.file_changes,
                events,
            )

    if not dry_run:
        transport.flush(config.flush_timeout_s)

    return RunSummary(
        topic=config.topic,
        dry_run=dry_run,
        repos=stats.repos,
        weeks=stats.weeks,
        commits=stats.commits,
        file_changes=stats.file_changes,
        events=events,
        skipped_commits=stats.skipped_commits,
        duration_s=round(time.monotonic() - started, 3),
        sample_event=sample_event,
    )