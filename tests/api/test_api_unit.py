"""Unit test cho Backend API chỉ đọc (FastAPI + fake ClickHouse)."""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from fastapi.testclient import TestClient

from api.app import main as api_main


class FakeClickHouseClient:
    """Client ClickHouse giả lập kết quả query cho unit test."""

    def __init__(
        self,
        *,
        health_row: tuple[Any, ...] | None = None,
        repo_rows: list[tuple[Any, ...]] | None = None,
        entropy_rows: list[tuple[Any, ...]] | None = None,
        risk_rows: list[tuple[Any, ...]] | None = None,
        churn_rows: list[tuple[Any, ...]] | None = None,
        commits_rows: list[tuple[Any, ...]] | None = None,
        has_labels: bool = False,
        bugfix_rows: list[tuple[Any, ...]] | None = None,
        author_rows: list[tuple[Any, ...]] | None = None,
        raise_on_query: Exception | None = None,
    ) -> None:
        self.health_row = health_row or (0, None, 0, None, 0, None, 0, None, 0)
        self.repo_rows = repo_rows or []
        self.entropy_rows = entropy_rows or []
        self.risk_rows = risk_rows or []
        self.churn_rows = churn_rows or []
        self.commits_rows = commits_rows or []
        self.has_labels = has_labels
        self.bugfix_rows = bugfix_rows or []
        self.author_rows = author_rows or []
        self.raise_on_query = raise_on_query
        self.calls: list[tuple[str, dict[str, Any] | None]] = []
        self.closed = False

    def query(self, sql: str, parameters: dict[str, Any] | None = None):
        self.calls.append((sql, parameters))
        if self.raise_on_query is not None:
            raise self.raise_on_query

        if "file_changes_count" in sql:
            return SimpleNamespace(first_row=self.health_row, result_rows=[self.health_row])
        if "UNION ALL" in sql and "min(week_start)" in sql:
            return SimpleNamespace(result_rows=self.repo_rows)
        if "FROM repo_week_entropy FINAL" in sql:
            return SimpleNamespace(result_rows=self.entropy_rows)
        if "FROM (" in sql and "file_week_risk FINAL" in sql:
            return SimpleNamespace(result_rows=self.risk_rows)
        if "sum(added)" in sql and "FROM daily_activity" in sql and "GROUP BY week_start" in sql:
            return SimpleNamespace(result_rows=self.churn_rows)
        if "isNotNull(is_bugfix)" in sql and "FROM (" in sql:
            row = (1 if self.has_labels else 0,)
            return SimpleNamespace(first_row=row, result_rows=[row])
        if "FROM file_changes FINAL" in sql and "uniqExactIf" in sql:
            return SimpleNamespace(result_rows=self.bugfix_rows)
        if "uniqExactMerge(commits)" in sql and "GROUP BY week_start" in sql:
            return SimpleNamespace(result_rows=self.commits_rows)
        if "GROUP BY author_email" in sql:
            return SimpleNamespace(result_rows=self.author_rows)
        return SimpleNamespace(result_rows=[], first_row=None)

    def close(self) -> None:
        self.closed = True


@pytest.fixture
def client():
    return TestClient(api_main.app)


def test_health_ok_and_degraded(client: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
    recent = datetime.now(timezone.utc) - timedelta(minutes=5)
    fake_healthy = FakeClickHouseClient(
        health_row=(10, recent, 4, recent, 2, recent, 1, recent, 3)
    )
    monkeypatch.setattr(api_main, "_clickhouse_client", lambda: fake_healthy)
    resp = client.get("/health")
    assert resp.status_code == 200
    body = resp.json()
    assert body["status"] == "ok"
    assert body["pipeline"]["status"] == "healthy"
    assert body["pipeline"]["record_counts"]["total"] == 20
    assert fake_healthy.closed is True

    fake_empty = FakeClickHouseClient()
    monkeypatch.setattr(api_main, "_clickhouse_client", lambda: fake_empty)
    resp_empty = client.get("/health")
    assert resp_empty.status_code == 200
    assert resp_empty.json()["pipeline"]["status"] == "no_data"

    old = datetime.now(timezone.utc) - timedelta(hours=3)
    fake_stale = FakeClickHouseClient(
        health_row=(1, old, 0, None, 0, None, 0, None, 0)
    )
    monkeypatch.setattr(api_main, "_clickhouse_client", lambda: fake_stale)
    resp_stale = client.get("/health")
    assert resp_stale.status_code == 200
    assert resp_stale.json()["pipeline"]["status"] == "stale"

    def broken_client():
        raise ConnectionError("ClickHouse down")

    monkeypatch.setattr(api_main, "_clickhouse_client", broken_client)
    resp_err = client.get("/health")
    assert resp_err.status_code == 503
    assert resp_err.json()["status"] == "degraded"


def test_repositories_merges_clickhouse_and_yaml(
    client: TestClient,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    repos_yaml = tmp_path / "repos.yaml"
    repos_yaml.write_text(
        "\n".join(
            [
                "repositories:",
                "  - name: Sqlite",
                "    clone_url: https://github.com/sqlite/sqlite.git",
                "    enabled: true",
                "    description: Sqlite DB",
                "  - name: linux",
                "    clone_url: https://github.com/torvalds/linux.git",
                "    enabled: true",
                "    description: Linux kernel",
            ]
        ),
        encoding="utf-8",
    )
    monkeypatch.setenv("REPOS_CONFIG_PATH", str(repos_yaml))

    fake = FakeClickHouseClient(
        repo_rows=[
            ("custom_extra", date(2026, 2, 2), date(2026, 2, 9)),
            ("sqlite_sqlite", date(2026, 1, 5), date(2026, 1, 19)),
        ]
    )
    monkeypatch.setattr(api_main, "_clickhouse_client", lambda: fake)

    resp = client.get("/repositories")
    assert resp.status_code == 200
    items = resp.json()
    assert [item["repo_id"] for item in items] == [
        "custom_extra",
        "sqlite_sqlite",
        "torvalds_linux",
    ]
    assert items[0]["display_name"] == "custom_extra"
    assert items[0]["earliest_week"] == "2026-02-02"
    assert items[1]["display_name"] == "Sqlite"
    assert items[1]["description"] == "Sqlite DB"
    assert items[1]["latest_week"] == "2026-01-19"
    assert items[2]["earliest_week"] is None
    assert items[2]["latest_week"] is None


def test_entropy_endpoint_and_validation(
    client: TestClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = FakeClickHouseClient(
        entropy_rows=[
            ("sqlite_sqlite", date(2026, 1, 5), 0, 0.0, None, None),
            ("sqlite_sqlite", date(2026, 1, 12), 1, 10.0, 0.0, 0.0),
            ("sqlite_sqlite", date(2026, 1, 19), 2, 20.0, 1.0, 1.0),
        ]
    )
    monkeypatch.setattr(api_main, "_clickhouse_client", lambda: fake)

    resp = client.get("/entropy", params={"repo": "sqlite_sqlite", "from": "2026-01-05", "to": "2026-01-19"})
    assert resp.status_code == 200
    data = resp.json()
    assert len(data) == 3
    assert data[0]["entropy_raw"] is None
    assert data[0]["entropy_norm"] is None
    assert data[1]["entropy_norm"] == 0.0
    assert data[2]["week_start"] == "2026-01-19"

    fake_empty = FakeClickHouseClient(entropy_rows=[])
    monkeypatch.setattr(api_main, "_clickhouse_client", lambda: fake_empty)
    assert client.get("/entropy", params={"repo": "unknown_repo"}).json() == []

    assert client.get("/entropy").status_code == 422
    assert client.get("/entropy", params={"repo": "   "}).status_code == 422
    assert client.get("/entropy", params={"repo": "r1", "from": "not-a-date"}).status_code == 422
    assert client.get("/entropy", params={"repo": "r1", "from": "2026-01-19", "to": "2026-01-05"}).status_code == 422


def test_risk_ranking_endpoint_and_validation(
    client: TestClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = FakeClickHouseClient(
        risk_rows=[
            ("sqlite_sqlite", date(2026, 1, 19), "src/a.c", 0.91, 0.25, 40.0, 3, 2, 0.42, "risk_logistic-20261218-001"),
            ("sqlite_sqlite", date(2026, 1, 19), "src/b.c", 0.45, None, None, None, None, None, "risk_logistic-20261218-001"),
        ]
    )
    monkeypatch.setattr(api_main, "_clickhouse_client", lambda: fake)

    resp = client.get("/risk-ranking", params={"repo": "sqlite_sqlite", "week": "2026-01-19", "limit": 50})
    assert resp.status_code == 200
    rows = resp.json()
    assert len(rows) == 2
    assert rows[0]["file_path"] == "src/a.c"
    assert rows[0]["churn_abs"] == 40.0
    assert rows[0]["churn_count"] == 3
    assert rows[0]["n_authors"] == 2
    assert rows[0]["entropy_contrib"] == 0.42
    assert rows[0]["model_version"] == "risk_logistic-20261218-001"
    assert rows[1]["churn_rel"] is None
    assert rows[1]["churn_abs"] is None

    assert client.get("/risk-ranking", params={"repo": "sqlite_sqlite"}).status_code == 422
    assert client.get("/risk-ranking", params={"repo": "   ", "week": "2026-01-19"}).status_code == 422
    assert client.get("/risk-ranking", params={"repo": "r1", "week": "2026-01-19", "limit": 0}).status_code == 422
    assert client.get("/risk-ranking", params={"repo": "r1", "week": "2026-01-19", "limit": 1001}).status_code == 422


def test_churn_weekly_and_commits_weekly(
    client: TestClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake_no_labels = FakeClickHouseClient(
        churn_rows=[(date(2026, 1, 5), 120, 30)],
        commits_rows=[(date(2026, 1, 5), 15), (date(2026, 1, 12), 8)],
        has_labels=False,
    )
    monkeypatch.setattr(api_main, "_clickhouse_client", lambda: fake_no_labels)

    churn_resp = client.get("/churn-weekly", params={"repo": "sqlite_sqlite"})
    assert churn_resp.status_code == 200
    assert churn_resp.json() == [
        {"week_start": "2026-01-05", "added": 120, "deleted": 30, "churn_abs": 150}
    ]
    assert client.get("/churn-weekly", params={"repo": "sqlite_sqlite", "from": "2026-02-02", "to": "2026-01-05"}).status_code == 422

    commits_resp = client.get("/commits-weekly", params={"repo": "sqlite_sqlite"})
    assert commits_resp.status_code == 200
    assert commits_resp.json() == [
        {"week_start": "2026-01-05", "commits": 15, "bugfix_commits": None},
        {"week_start": "2026-01-12", "commits": 8, "bugfix_commits": None},
    ]

    fake_with_labels = FakeClickHouseClient(
        commits_rows=[(date(2026, 1, 5), 15), (date(2026, 1, 12), 8)],
        has_labels=True,
        bugfix_rows=[(date(2026, 1, 5), 10, 3), (date(2026, 1, 12), 0, 0)],
    )
    monkeypatch.setattr(api_main, "_clickhouse_client", lambda: fake_with_labels)
    commits_labeled = client.get("/commits-weekly", params={"repo": "sqlite_sqlite"})
    assert commits_labeled.status_code == 200
    assert commits_labeled.json() == [
        {"week_start": "2026-01-05", "commits": 15, "bugfix_commits": 3},
        {"week_start": "2026-01-12", "commits": 8, "bugfix_commits": None},
    ]


def test_authors_hides_email_and_returns_opaque_id(
    client: TestClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = FakeClickHouseClient(
        author_rows=[
            ("alice@example.com", "Alice", 25, 400, 100),
            ("bob@example.com", "", 10, 50, 20),
        ]
    )
    monkeypatch.setattr(api_main, "_clickhouse_client", lambda: fake)

    resp = client.get("/authors", params={"repo": "sqlite_sqlite", "limit": 8})
    assert resp.status_code == 200
    payload_text = resp.text
    assert "@" not in payload_text
    assert "author_email" not in payload_text

    items = resp.json()
    assert len(items) == 2
    assert items[0]["author_id"].startswith("author-")
    assert items[0]["author_name"] == "Alice"
    assert items[0]["commits"] == 25
    assert items[1]["author_name"] == items[1]["author_id"]


def test_openapi_lists_all_readonly_endpoints_and_503_on_ch_error(
    client: TestClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    openapi = client.get("/openapi.json")
    assert openapi.status_code == 200
    paths = openapi.json()["paths"]
    expected = {
        "/health",
        "/repositories",
        "/entropy",
        "/risk-ranking",
        "/churn-weekly",
        "/commits-weekly",
        "/authors",
    }
    assert expected.issubset(set(paths.keys()))
    for path in expected:
        assert list(paths[path].keys()) == ["get"]

    fake_err = FakeClickHouseClient(raise_on_query=RuntimeError("boom"))
    monkeypatch.setattr(api_main, "_clickhouse_client", lambda: fake_err)
    err_resp = client.get("/entropy", params={"repo": "sqlite_sqlite"})
    assert err_resp.status_code == 503
    assert "detail" in err_resp.json()
    assert fake_err.closed is True
