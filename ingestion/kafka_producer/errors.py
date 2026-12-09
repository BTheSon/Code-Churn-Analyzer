"""Lỗi của Kafka producer (KFK-01), mang mã ổn định cho CLI/exit code."""

from __future__ import annotations


class ProducerError(Exception):
    code = "PRODUCER_ERROR"

    def __init__(self, message: str) -> None:
        super().__init__(message)
        self.message = message

    def __str__(self) -> str:  # pragma: no cover - hiển thị
        return f"[{self.code}] {self.message}"


class ConfigError(ProducerError):
    """Cấu hình/CLI không hợp lệ."""

    code = "CONFIG_ERROR"


class FeedError(ProducerError):
    """Normalized feed sai contract hoặc thiếu dữ liệu."""

    code = "FEED_ERROR"


class SendError(ProducerError):
    """Gửi Kafka thất bại."""

    code = "SEND_ERROR"