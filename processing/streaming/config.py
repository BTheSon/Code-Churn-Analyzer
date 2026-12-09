"""Cấu hình Spark Structured Streaming ingestion (STR-01)."""

from __future__ import annotations

import os
from dataclasses import dataclass, replace
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_CHECKPOINT_DIR = PROJECT_ROOT / "data" / "checkpoints" / "streaming" / "file_changes"
DEFAULT_QUARANTINE_DIR = PROJECT_ROOT / "data" / "streaming_quarantine"


class StreamingConfigError(ValueError):
    """Cấu hình streaming không hợp lệ."""


def _env_int(name: str, default: int, minimum: int = 1) -> int:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        value = int(raw)
    except ValueError as exc:
        raise StreamingConfigError(f"{name} phải là số nguyên, nhận {raw!r}") from exc
    if value < minimum:
        raise StreamingConfigError(f"{name} phải >= {minimum}, nhận {value}")
    return value


@dataclass(frozen=True)
class StreamingConfig:
    kafka_bootstrap_servers: str = "localhost:9092"
    topic: str = "commits.raw"
    starting_offsets: str = "earliest"
    checkpoint_dir: Path = DEFAULT_CHECKPOINT_DIR
    quarantine_root: Path = DEFAULT_QUARANTINE_DIR
    trigger_interval: str = "10 seconds"
    query_name: str = "file_changes_ingest"
    max_offsets_per_trigger: int | None = None
    fail_on_data_loss: bool = False

    def __post_init__(self) -> None:
        if not self.kafka_bootstrap_servers.strip():
            raise StreamingConfigError("kafka.bootstrap.servers không được rỗng")
        if not self.topic.strip():
            raise StreamingConfigError("topic không được rỗng")
        if self.starting_offsets not in ("earliest", "latest"):
            raise StreamingConfigError(
                f"starting_offsets phải là earliest/latest, nhận {self.starting_offsets!r}"
            )
        if not str(self.checkpoint_dir).strip():
            raise StreamingConfigError("checkpoint_dir không được rỗng")
        if not str(self.quarantine_root).strip():
            raise StreamingConfigError("quarantine_root không được rỗng")
        if not self.trigger_interval.strip():
            raise StreamingConfigError("trigger_interval không được rỗng")
        if not self.query_name.strip():
            raise StreamingConfigError("query_name không được rỗng")
        if self.max_offsets_per_trigger is not None and self.max_offsets_per_trigger < 1:
            raise StreamingConfigError("max_offsets_per_trigger phải >= 1")

    @classmethod
    def from_env(cls, **overrides: object) -> "StreamingConfig":
        raw_max = os.getenv("STREAM_MAX_OFFSETS_PER_TRIGGER")
        config = cls(
            kafka_bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
            topic=os.getenv("KAFKA_TOPIC", "commits.raw"),
            starting_offsets=os.getenv("STREAM_STARTING_OFFSETS", "earliest"),
            checkpoint_dir=Path(os.getenv("CHECKPOINT_DIR", str(DEFAULT_CHECKPOINT_DIR))),
            quarantine_root=Path(
                os.getenv("STREAM_QUARANTINE_DIR", str(DEFAULT_QUARANTINE_DIR))
            ),
            trigger_interval=os.getenv("STREAM_TRIGGER_INTERVAL", "10 seconds"),
            query_name=os.getenv("STREAM_QUERY_NAME", "file_changes_ingest"),
            max_offsets_per_trigger=int(raw_max) if raw_max and raw_max.strip() else None,
            fail_on_data_loss=os.getenv("STREAM_FAIL_ON_DATA_LOSS", "false").lower()
            in ("1", "true", "yes"),
        )
        clean = {key: value for key, value in overrides.items() if value is not None}
        return replace(config, **clean) if clean else config