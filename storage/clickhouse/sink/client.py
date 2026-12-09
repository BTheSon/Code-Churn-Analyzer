"""Client ClickHouse tối thiểu, không phụ thuộc thư viện ngoài.

Dùng HTTP interface của ClickHouse (mặc định cổng 8123) qua urllib. Nhờ vậy
sink chạy được trong mọi venv mà không cần cài thêm gói, và test tích hợp có
thể trỏ vào container bất kỳ qua biến môi trường.
"""

from __future__ import annotations

import json
import os
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Mapping, Protocol, Sequence

from .errors import ClickHouseError, ValidationError


class ClickHouseClient(Protocol):
    """Giao thức tối thiểu mà sink cần."""

    def command(self, sql: str) -> dict[str, str]:
        ...

    def query(self, sql: str) -> list[dict[str, Any]]:
        ...

    def insert_rows(
        self, table: str, columns: Sequence[str], rows: Sequence[Mapping[str, Any]]
    ) -> int:
        ...


def _columns_sql(columns: Sequence[str]) -> str:
    if not columns:
        raise ValidationError("Danh sách cột rỗng")
    return ", ".join(columns)


class HttpClickHouseClient:
    """Client ClickHouse qua HTTP interface."""

    def __init__(
        self,
        host: str = "localhost",
        port: int = 8123,
        username: str = "default",
        password: str = "",
        database: str = "default",
        timeout: float = 30.0,
        secure: bool = False,
    ) -> None:
        self.host = host
        self.port = int(port)
        self.username = username
        self.password = password
        self.database = database
        self.timeout = float(timeout)
        self.secure = secure

    @classmethod
    def from_env(cls) -> "HttpClickHouseClient":
        return cls(
            host=os.getenv("CLICKHOUSE_HOST", "localhost"),
            port=int(os.getenv("CLICKHOUSE_HTTP_PORT", "8123")),
            username=os.getenv("CLICKHOUSE_USER", "default"),
            password=os.getenv("CLICKHOUSE_PASSWORD", ""),
            database=os.getenv("CLICKHOUSE_DB", "default"),
            timeout=float(os.getenv("CLICKHOUSE_QUERY_TIMEOUT", "30")),
            secure=os.getenv("CLICKHOUSE_SECURE", "").lower() in ("1", "true", "yes"),
        )

    # -- HTTP ---------------------------------------------------------------
    def _request(self, sql: str, body: bytes | None = None) -> tuple[dict[str, str], bytes]:
        scheme = "https" if self.secure else "http"
        params = urllib.parse.urlencode(
            {"database": self.database, "wait_end_of_query": "1"}
        )
        url = f"{scheme}://{self.host}:{self.port}/?{params}"
        data = sql.encode("utf-8") if body is None else sql.encode("utf-8") + b"\n" + body
        request = urllib.request.Request(url, data=data, method="POST")
        request.add_header("X-ClickHouse-User", self.username)
        request.add_header("X-ClickHouse-Key", self.password)
        request.add_header("Content-Type", "text/plain; charset=utf-8")

        try:
            with urllib.request.urlopen(request, timeout=self.timeout) as response:
                return dict(response.headers.items()), response.read()
        except urllib.error.HTTPError as exc:
            detail = exc.read().decode("utf-8", errors="replace")
            raise ClickHouseError(f"ClickHouse HTTP {exc.code}: {detail.strip()[:800]}") from exc
        except urllib.error.URLError as exc:
            raise ClickHouseError(f"Không kết nối được ClickHouse: {exc.reason}") from exc

    # -- API ----------------------------------------------------------------
    def command(self, sql: str) -> dict[str, str]:
        headers, _ = self._request(sql)
        return _parse_summary(headers)

    def query(self, sql: str) -> list[dict[str, Any]]:
        statement = sql.strip().rstrip(";")
        if " FORMAT " not in statement.upper():
            statement += " FORMAT JSON"
        _, payload = self._request(statement)
        text = payload.decode("utf-8", errors="replace").strip()
        if not text:
            return []
        try:
            parsed = json.loads(text)
        except json.JSONDecodeError as exc:
            raise ClickHouseError(f"Kết quả không phải JSON: {text[:300]}") from exc
        return list(parsed.get("data", []))

    def insert_rows(
        self, table: str, columns: Sequence[str], rows: Sequence[Mapping[str, Any]]
    ) -> int:
        if not rows:
            return 0
        header = f"INSERT INTO {table} ({_columns_sql(columns)}) FORMAT JSONEachRow"
        body = "\n".join(
            json.dumps(row, ensure_ascii=False, allow_nan=False, default=str) for row in rows
        ).encode("utf-8")
        headers, _ = self._request(header, body=body)
        summary = _parse_summary(headers)
        try:
            return int(summary.get("written_rows", len(rows)))
        except (TypeError, ValueError):
            return len(rows)

    def ping(self) -> None:
        self.query("SELECT 1 AS ok")


def _parse_summary(headers: Mapping[str, str]) -> dict[str, str]:
    raw = None
    for key, value in headers.items():
        if key.lower() == "x-clickhouse-summary":
            raw = value
            break
    if not raw:
        return {}
    try:
        return {str(k): str(v) for k, v in json.loads(raw).items()}
    except json.JSONDecodeError:
        return {}