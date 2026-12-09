"""Ghi record lỗi ra thư mục quarantine theo batch (idempotent khi retry)."""

from __future__ import annotations

import logging
from pathlib import Path

from pyspark.sql import DataFrame

LOGGER = logging.getLogger(__name__)


def write_quarantine(invalid: DataFrame, root: Path, batch_id: int) -> Path | None:
    """Ghi invalid rows vào root/batch_id=<id>, overwrite để retry không nhân đôi."""

    if not invalid.take(1):
        return None
    path = Path(root) / f"batch_id={batch_id}"
    invalid.write.mode("overwrite").json(path.as_posix())
    LOGGER.warning("Đã quarantine record lỗi vào %s", path)
    return path