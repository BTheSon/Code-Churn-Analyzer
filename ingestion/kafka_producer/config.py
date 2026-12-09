"""Cấu hình producer từ biến môi trường + CLI."""

from __future__ import annotations

import os
from dataclasses import dataclass, replace

from .errors import ConfigError


def _env_int(name: str, default: int, minimum: int = 0) -> int:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        value = int(raw)
    except ValueError as exc:
        raise ConfigError(f"{name} phải là số nguyên, nhận {raw!r}") from exc
    if value < minimum:
        raise ConfigError(f"{name} phải >= {minimum}, nhận {value}")
    return value


def _env_bool(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return default
    lowered = raw.strip().lower()
    if lowered in ("1", "true", "yes", "on"):
        return True
    if lowered in ("0", "false", "no", "off"):
        return False
    raise ConfigError(f"{name} phải là true/false, nhận {raw!r}")


@dataclass(frozen=True)
class ProducerConfig:
    bootstrap_servers: str = "localhost:9092"
    topic: str = "commits.raw"
    acks: str = "all"
    retries: int = 10
    idempotence: bool = True
    security_protocol: str | None = None
    linger_ms: int = 10
    batch_size: int = 16384
    delivery_timeout_ms: int = 120000
    request_timeout_ms: int = 30000
    flush_timeout_s: float = 30.0

    def __post_init__(self) -> None:
        if not self.bootstrap_servers.strip():
            raise ConfigError("bootstrap.servers không được rỗng")
        if not self.topic.strip():
            raise ConfigError("topic không được rỗng")
        if self.acks not in ("0", "1", "all"):
            raise ConfigError(f"acks phải thuộc 0/1/all, nhận {self.acks!r}")
        if self.retries < 0:
            raise ConfigError("retries phải >= 0")
        if self.linger_ms < 0 or self.batch_size <= 0:
            raise ConfigError("linger.ms/batch.size không hợp lệ")
        if self.delivery_timeout_ms <= 0 or self.request_timeout_ms <= 0:
            raise ConfigError("delivery/request timeout phải > 0")
        if self.flush_timeout_s <= 0:
            raise ConfigError("flush_timeout_s phải > 0")
        if self.idempotence and self.acks != "all":
            raise ConfigError("enable.idempotence yêu cầu acks=all")
        if self.idempotence and self.retries == 0:
            raise ConfigError("enable.idempotence yêu cầu retries > 0")

    @classmethod
    def from_env(cls, **overrides: object) -> "ProducerConfig":
        config = cls(
            bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
            topic=os.getenv("KAFKA_TOPIC", "commits.raw"),
            acks=os.getenv("KAFKA_ACKS", "all"),
            retries=_env_int("KAFKA_RETRIES", 10),
            idempotence=_env_bool("KAFKA_IDEMPOTENCE", True),
            security_protocol=os.getenv("KAFKA_SECURITY_PROTOCOL") or None,
            linger_ms=_env_int("KAFKA_LINGER_MS", 10),
            batch_size=_env_int("KAFKA_BATCH_SIZE", 16384, minimum=1),
            delivery_timeout_ms=_env_int("KAFKA_DELIVERY_TIMEOUT_MS", 120000, minimum=1),
            request_timeout_ms=_env_int("KAFKA_REQUEST_TIMEOUT_MS", 30000, minimum=1),
            flush_timeout_s=float(os.getenv("KAFKA_FLUSH_TIMEOUT_S", "30")),
        )
        clean = {key: value for key, value in overrides.items() if value is not None}
        return replace(config, **clean) if clean else config

    def to_librdkafka(self) -> dict[str, object]:
        """Map sang cấu hình confluent-kafka (librdkafka)."""

        config: dict[str, object] = {
            "bootstrap.servers": self.bootstrap_servers,
            "acks": self.acks,
            "retries": self.retries,
            "enable.idempotence": self.idempotence,
            "linger.ms": self.linger_ms,
            "batch.size": self.batch_size,
            "delivery.timeout.ms": self.delivery_timeout_ms,
            "request.timeout.ms": self.request_timeout_ms,
        }
        if self.security_protocol:
            config["security.protocol"] = self.security_protocol
        return config