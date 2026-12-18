"""Integration test Backend API trên ClickHouse 24.3 thật (TC-07, TC-08)."""

from __future__ import annotations

import os
from datetime import date, datetime, timezone
from pathlib import Path

import clickhouse_connect
import pytest
from fastapi.testclient import TestClient

from api.app import main as api_main

pytestmark = pytest.mark.skipif(
    os.getenv("CLICKHOUSE_INTEGRATION") != "1",
    reason="Đặt CLICKHOUSE_INTEGRATION=1 và bật ClickHouse để chạy integration test API",
)

DATABASE = "ch_api_it"
INIT_SQL_PATH = Path(__file__).resolve().parents[2] / "storage" / "clickhouse" / "init.sql"


def _connect(database: str = "default"):
    return clickhouse_connect.get_client(
        host=os.getenv("CLICKHOUSE_HOST", "localhost"),
        port=int(os.getenv("CLICKHOUSE_HTTP_PORT", "8123")),
        username=os.getenv("CLICKHOUSE_USER", "default"),
        password=os.getenv("CLICKHOUSE_PASSWORD", ""),
        database=database,
        connect_timeout=10.0,
        send_receive_timeout=30.0,
    )


def _split_statements(sql_text: str) -> list[str]:
    lines = [line for line in sql_text.splitlines() if not line.lstrip().startswith("--")]
    cleaned = "\n".join(lines)
    return [stmt.strip() for stmt in cleaned.split(";") if stmt.strip()]


@pytest.fixture(scope="module")
def ch_api_db(tmp_path_factory: pytest.TempPathFactory):
    admin = _connect("default")
    try:
        admin.ping()
    except Exception as exc:  # pragma: no cover - phụ thuộc môi trường
        pytest.skip(f"ClickHouse không sẵn sàng: {exc}")

    admin.command(f"DROP DATABASE IF EXISTS {DATABASE}")
    admin.command(f"CREATE DATABASE {DATABASE}")
    client = _connect(DATABASE)
    try:
        for stmt in _split_statements(INIT_SQL_PATH.read_text(encoding="utf-8")):
            client.command(stmt)

        # Nạp repo_week_entropy gồm 2 bản ghi trùng khóa với updated_at khác nhau, tuần n=0 NULL, n=1 = 0.0
        t_old = datetime(2026, 1, 10, 10, 0, 0, tzinfo=timezone.utc)
        t_new = datetime(2026, 1, 10, 11, 0, 0, tzinfo=timezone.utc)
        client.insert(
            "repo_week_entropy",
            [
                ["sqlite_sqlite", date(2026, 1, 5), 0, 0.0, None, None, t_new],
                ["sqlite_sqlite", date(2026, 1, 12), 1, 10.0, 0.0, 0.0, t_new],
                ["sqlite_sqlite", date(2026, 1, 19), 2, 20.0, 0.5, 0.5, t_old],
                ["sqlite_sqlite", date(2026, 1, 19), 2, 25.0, 0.9, 0.9, t_new],
            ],
            column_names=[
                "repo",
                "week_start",
                "n_files",
                "total_churn",
                "entropy_raw",
                "entropy_norm",
                "updated_at",
            ],
        )

        # Nạp file_week_metrics (chỉ có cho src/a.c, thiếu src/no_metrics.c để kiểm chứng LEFT JOIN NULL)
        client.insert(
            "file_week_metrics",
            [
                ["sqlite_sqlite", date(2026, 1, 19), "src/a.c", 15.0, None, 0.2, 2, 1, 0.45, t_old],
                ["sqlite_sqlite", date(2026, 1, 19), "src/a.c", 20.0, 0.25, 0.25, 3, 2, 0.55, t_new],
            ],
            column_names=[
                "repo",
                "week_start",
                "file_path",
                "churn_abs",
                "churn_rel",
                "delete_ratio",
                "churn_count",
                "n_authors",
                "entropy_contrib",
                "updated_at",
            ],
        )

        # Nạp file_week_risk gồm bản ghi cũ/mới và 1 file không có dòng metrics tương ứng
        client.insert(
            "file_week_risk",
            [
                ["sqlite_sqlite", date(2026, 1, 19), "src/a.c", 0.50, "risk_logistic-old", t_old],
                ["sqlite_sqlite", date(2026, 1, 19), "src/a.c", 0.88, "risk_logistic-new", t_new],
                ["sqlite_sqlite", date(2026, 1, 19), "src/no_metrics.c", 0.62, "risk_logistic-new", t_new],
            ],
            column_names=["repo", "week_start", "file_path", "risk_score", "model_version", "updated_at"],
        )

        # Nạp file_changes kích hoạt daily_activity_mv
        client.insert(
            "file_changes",
            [
                [
                    "sqlite_sqlite",
                    "c1",
                    "src/a.c",
                    datetime(2026, 1, 19, 9, 0, 0, tzinfo=timezone.utc),
                    "Alice",
                    "alice@example.com",
                    12,
                    3,
                    100,
                    None,
                    "",
                    1,
                    t_new,
                ],
                [
                    "sqlite_sqlite",
                    "c2",
                    "src/a.c",
                    datetime(2026, 1, 20, 10, 0, 0, tzinfo=timezone.utc),
                    "Bob",
                    "bob@example.com",
                    4,
                    1,
                    103,
                    None,
                    "",
                    1,
                    t_new,
                ],
            ],
            column_names=[
                "repo",
                "commit_hash",
                "file_path",
                "committed_at",
                "author_name",
                "author_email",
                "added_lines",
                "deleted_lines",
                "loc_after",
                "is_bugfix",
                "churn_type",
                "schema_version",
                "updated_at",
            ],
        )

        yield client
    finally:
        client.close()
        admin.command(f"DROP DATABASE IF EXISTS {DATABASE}")
        admin.close()


def test_api_end_to_end_against_real_clickhouse(
    ch_api_db,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("CLICKHOUSE_DB", DATABASE)
    client = TestClient(api_main.app)

    health = client.get("/health")
    assert health.status_code == 200
    assert health.json()["status"] == "ok"

    repos = client.get("/repositories")
    assert repos.status_code == 200
    repo_list = repos.json()
    assert repo_list[0]["repo_id"] == "sqlite_sqlite"
    assert repo_list[0]["earliest_week"] == "2026-01-05"
    assert repo_list[0]["latest_week"] == "2026-01-19"

    entropy = client.get("/entropy", params={"repo": "sqlite_sqlite"})
    assert entropy.status_code == 200
    ent_rows = entropy.json()
    assert len(ent_rows) == 3
    assert ent_rows[0]["entropy_raw"] is None
    assert ent_rows[0]["entropy_norm"] is None
    assert ent_rows[1]["entropy_norm"] == 0.0
    assert ent_rows[2]["entropy_norm"] == pytest.approx(0.9)

    risk = client.get("/risk-ranking", params={"repo": "sqlite_sqlite", "week": "2026-01-19"})
    assert risk.status_code == 200
    risk_rows = risk.json()
    assert len(risk_rows) == 2
    assert risk_rows[0]["file_path"] == "src/a.c"
    assert risk_rows[0]["risk_score"] == pytest.approx(0.88)
    assert risk_rows[0]["churn_abs"] == pytest.approx(20.0)
    assert risk_rows[0]["n_authors"] == 2
    assert risk_rows[0]["model_version"] == "risk_logistic-new"
    # Dòng không có metrics tương ứng phải trả null chứ không trả 0 giả
    assert risk_rows[1]["file_path"] == "src/no_metrics.c"
    assert risk_rows[1]["churn_rel"] is None
    assert risk_rows[1]["churn_abs"] is None
    assert risk_rows[1]["churn_count"] is None
    assert risk_rows[1]["n_authors"] is None
    assert risk_rows[1]["entropy_contrib"] is None

    churn = client.get("/churn-weekly", params={"repo": "sqlite_sqlite"})
    assert churn.status_code == 200
    assert churn.json() == [
        {"week_start": "2026-01-19", "added": 16, "deleted": 4, "churn_abs": 20}
    ]

    commits = client.get("/commits-weekly", params={"repo": "sqlite_sqlite"})
    assert commits.status_code == 200
    assert commits.json() == [
        {"week_start": "2026-01-19", "commits": 2, "bugfix_commits": None}
    ]

    authors = client.get("/authors", params={"repo": "sqlite_sqlite"})
    assert authors.status_code == 200
    assert "@" not in authors.text
    assert len(authors.json()) == 2
