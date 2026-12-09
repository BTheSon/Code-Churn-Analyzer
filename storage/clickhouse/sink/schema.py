"""Áp DDL canonical và tạo bảng staging."""

from __future__ import annotations

from pathlib import Path

from .client import ClickHouseClient
from .tables import STAGED_TABLES


INIT_SQL_PATH = Path(__file__).resolve().parents[1] / "init.sql"


def load_init_sql(path: Path | None = None) -> list[str]:
    """Đọc init.sql và tách thành các câu lệnh đã bỏ comment dòng."""

    sql_path = Path(path) if path else INIT_SQL_PATH
    if not sql_path.exists():
        from .errors import SchemaError

        raise SchemaError(f"Không tìm thấy DDL: {sql_path}")

    text = sql_path.read_text(encoding="utf-8-sig")
    body = "\n".join(line for line in text.splitlines() if not line.strip().startswith("--"))
    statements = [chunk.strip() for chunk in body.split(";")]
    return [chunk for chunk in statements if chunk]


def ensure_schema(client: ClickHouseClient, path: Path | None = None) -> None:
    """Tạo 5 bảng + MV + ledger + staging nếu chưa có."""

    for statement in load_init_sql(path):
        client.command(statement)

    for spec in STAGED_TABLES:
        client.command(
            f"CREATE TABLE IF NOT EXISTS {spec.staging} AS {spec.name}"
        )