"""Kafka producer cho normalized feed (KFK-01).

Đọc `data/cleaned` và phát hai loại event (`commit`, `file_change`) lên topic
`commits.raw` theo `contracts/kafka-event-contract.md` (DEC-17).
"""

from __future__ import annotations

from .config import ProducerConfig
from .errors import ConfigError, FeedError, ProducerError, SendError
from .events import (
    SCHEMA_VERSION,
    build_commit_event,
    build_file_change_event,
    encode_event,
    event_id_commit,
    event_id_file_change,
)
from .feed import CommitSession, FeedStats, discover_repos, discover_weeks, iter_sessions
from .runner import RunSummary, run
from .transport import ConfluentEventTransport, EventTransport

__all__ = [
    "CommitSession",
    "ConfluentEventTransport",
    "ConfigError",
    "EventTransport",
    "FeedError",
    "FeedStats",
    "ProducerConfig",
    "ProducerError",
    "RunSummary",
    "SCHEMA_VERSION",
    "SendError",
    "build_commit_event",
    "build_file_change_event",
    "discover_repos",
    "discover_weeks",
    "encode_event",
    "event_id_commit",
    "event_id_file_change",
    "iter_sessions",
    "run",
]