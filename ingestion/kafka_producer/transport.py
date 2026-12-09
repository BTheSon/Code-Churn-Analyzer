"""Transport Kafka thật (confluent-kafka) và giao thức cho test.

confluent-kafka được import muộn để unit test không cần cài đặt.
"""

from __future__ import annotations

import logging
from functools import partial
from typing import Protocol

from .config import ProducerConfig
from .errors import ConfigError, SendError

LOGGER = logging.getLogger(__name__)


class EventTransport(Protocol):
    def send(self, topic: str, key: str, value: bytes, event_id: str) -> None:
        ...

    def flush(self, timeout: float) -> None:
        ...


class ConfluentEventTransport:
    """Bọc confluent_kafka.Producer với idempotence/retry theo config."""

    def __init__(self, config: ProducerConfig) -> None:
        try:
            from confluent_kafka import KafkaException, Producer
        except ImportError as exc:  # pragma: no cover - phụ thuộc môi trường
            raise ConfigError(
                "Thiếu confluent-kafka. Cài: pip install 'confluent-kafka>=2.6'"
            ) from exc

        self._kafka_exception = KafkaException
        self._config = config
        self._producer = Producer(config.to_librdkafka())
        self._errors: list[str] = []
        self._delivered = 0
        self._attempted = 0

    def _on_delivery(self, event_id: str, error, message) -> None:
        if error is not None:
            detail = f"{event_id}: {error}"
            self._errors.append(detail)
            LOGGER.error("Gửi thất bại %s", detail)
            return
        self._delivered += 1
        LOGGER.debug(
            "Đã gửi event_id=%s topic=%s partition=%s offset=%s",
            event_id,
            message.topic(),
            message.partition(),
            message.offset(),
        )

    def send(self, topic: str, key: str, value: bytes, event_id: str) -> None:
        self._attempted += 1
        LOGGER.debug("Gửi event_id=%s repo_id=%s bytes=%s", event_id, key, len(value))
        while True:
            try:
                self._producer.produce(
                    topic,
                    key=key.encode("utf-8"),
                    value=value,
                    on_delivery=partial(self._on_delivery, event_id),
                )
                self._producer.poll(0)
                return
            except BufferError:
                # Hàng đợi nội bộ đầy: phục vụ callback rồi thử lại.
                self._producer.poll(0.5)
            except self._kafka_exception as exc:
                raise SendError(f"produce() thất bại: {exc}") from exc

    def flush(self, timeout: float) -> None:
        remaining = self._producer.flush(timeout)
        if remaining:
            raise SendError(f"Còn {remaining} message chưa gửi được sau {timeout}s")
        if self._errors:
            raise SendError(
                f"{len(self._errors)} message gửi thất bại; lỗi đầu tiên: {self._errors[0]}"
            )
        LOGGER.info("Đã gửi xong %s/%s message", self._delivered, self._attempted)