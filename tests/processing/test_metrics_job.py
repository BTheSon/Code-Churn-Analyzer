"""Unit test cho MET-01 (processing.metrics_job) dùng Spark local + fake ClickHouse."""

from __future__ import annotations

import json
import math
import re
from datetime import date
from pathlib import Path

import pytest

from processing.metrics import MetricsValidationError
from processing.metrics_job import MetricsJobConfig, run_metrics_job
from processing.metrics_job.cli import main as cli_main
from processing.spark import create_spark_session


@pytest.fixture(scope="module")
def spark():
    session = create_spark_session(
        app_name="test-met01",
        driver_memory="1g",
        shuffle_partitions=2,
    )
    yield session
    session.stop()


class FakeClickHouseClient:
    def __init__(self, file_changes_rows: list[dict]) -> None:
        self.file_changes_rows = list(file_changes_rows)
        self.commands: list[str] = []
        self.queries: list[str] = []
        self.inserts: dict[str, list[dict]] = {}
        self.committed: set[tuple[str, str]] = set()

    def command(self, sql: str) -> dict[str, str]:
        self.commands.append(sql)
        return {}

    def query(self, sql: str) -> list[dict]:
        self.queries.append(sql)
        if "FROM file_changes FINAL" in sql:
            return list(self.file_changes_rows)
        if "_sync_ledger" in sql and "batch_id =" in sql:
            m_batch = re.search(r"batch_id = '([^']+)'", sql)
            m_table = re.search(r"target_table = '([^']+)'", sql)
            key = (m_batch.group(1) if m_batch else "", m_table.group(1) if m_table else "")
            if key in self.committed:
                return [
                    {
                        "batch_id": key[0],
                        "status": "committed",
                        "checksum": "",
                        "rows_written": "1",
                        "source_version": "2026-12-10 00:00:00.000",
                    }
                ]
            return []
        return []

    def insert_rows(self, table: str, columns, rows) -> int:
        bucket = self.inserts.setdefault(table, [])
        bucket.extend(dict(r) for r in rows)
        return len(rows)


def _row(
    *,
    repo: str = "r1",
    commit_hash: str = "c1",
    file_path: str = "a.py",
    committed_at: str = "2026-01-05 10:00:00",
    author_email: str = "alice@example.com",
    added_lines: int = 10,
    deleted_lines: int = 2,
    loc_after: int | None = 100,
) -> dict:
    return {
        "repo": repo,
        "commit_hash": commit_hash,
        "file_path": file_path,
        "committed_at": committed_at,
        "author_email": author_email,
        "added_lines": added_lines,
        "deleted_lines": deleted_lines,
        "loc_after": loc_after,
    }


def test_metrics_job_computes_edge_cases_and_writes_via_sink(spark, tmp_path: Path):
    # Tuần 2026-01-05 (n=0): 2 file đều churn=0, loc_after=0 và loc_after=-1
    # Tuần 2026-01-12 (n=1): 1 file churn=10, loc_after=None
    # Tuần 2026-01-19 (n=2): 2 file churn đều = 8 (entropy_norm=1.0), 1 file trùng khóa dedupe
    rows = [
        _row(commit_hash="c0a", file_path="z0.py", committed_at="2026-01-05 10:00:00", added_lines=0, deleted_lines=0, loc_after=0),
        _row(commit_hash="c0b", file_path="z1.py", committed_at="2026-01-06 10:00:00", added_lines=0, deleted_lines=0, loc_after=-1),
        _row(commit_hash="c1", file_path="one.py", committed_at="2026-01-12 09:00:00", added_lines=6, deleted_lines=4, loc_after=None),
        _row(commit_hash="c2a", file_path="e1.py", committed_at="2026-01-19 08:00:00", author_email="a@x.com", added_lines=5, deleted_lines=3, loc_after=40),
        _row(commit_hash="c2a", file_path="e1.py", committed_at="2026-01-19 08:00:00", author_email="a@x.com", added_lines=5, deleted_lines=3, loc_after=40),
        _row(commit_hash="c2b", file_path="e2.py", committed_at="2026-01-19 09:00:00", author_email="b@x.com", added_lines=4, deleted_lines=4, loc_after=80),
    ]
    client = FakeClickHouseClient(rows)
    meta_path = tmp_path / "quality.json"
    config = MetricsJobConfig(
        input_source="clickhouse",
        repos=("r1",),
        start_week=date(2026, 1, 5),
        end_week=date(2026, 1, 19),
        metadata_path=meta_path,
        source_version="2026-12-10T00:00:00Z",
    )

    result = run_metrics_job(spark, config, client_factory=lambda: client)

    assert result.repos == ("r1",)
    assert result.weeks_count == 3
    assert result.file_week_rows == 5
    assert result.entropy_rows == 3

    fw_rows = {
        (r["week_start"], r["file_path"]): r
        for r in client.inserts["file_week_metrics_staging"]
    }
    # delete_ratio = sum(deleted)/churn_abs (DEC-22); NULL khi churn_abs=0
    assert fw_rows[("2026-01-05", "z0.py")]["delete_ratio"] is None
    assert fw_rows[("2026-01-05", "z1.py")]["delete_ratio"] is None
    assert fw_rows[("2026-01-12", "one.py")]["delete_ratio"] == pytest.approx(4 / 10)
    assert fw_rows[("2026-01-19", "e1.py")]["delete_ratio"] == pytest.approx(3 / 8)
    assert fw_rows[("2026-01-19", "e2.py")]["delete_ratio"] == pytest.approx(4 / 8)
    # loc=0, loc=-1, loc=None -> churn_rel=None
    assert fw_rows[("2026-01-05", "z0.py")]["churn_rel"] is None
    assert fw_rows[("2026-01-05", "z1.py")]["churn_rel"] is None
    assert fw_rows[("2026-01-12", "one.py")]["churn_rel"] is None
    # dedupe: c2a không bị cộng đôi -> churn_abs = 8, churn_count = 1
    assert fw_rows[("2026-01-19", "e1.py")]["churn_abs"] == 8.0
    assert fw_rows[("2026-01-19", "e1.py")]["churn_count"] == 1
    assert fw_rows[("2026-01-19", "e1.py")]["churn_rel"] == pytest.approx(8.0 / 40.0)
    assert fw_rows[("2026-01-05", "z0.py")]["entropy_contrib"] is None

    ent_rows = {
        r["week_start"]: r for r in client.inserts["repo_week_entropy_staging"]
    }
    assert ent_rows["2026-01-05"]["n_files"] == 0
    assert ent_rows["2026-01-05"]["entropy_raw"] is None
    assert ent_rows["2026-01-05"]["entropy_norm"] is None
    assert ent_rows["2026-01-12"]["n_files"] == 1
    assert ent_rows["2026-01-12"]["entropy_norm"] == 0.0
    assert ent_rows["2026-01-19"]["n_files"] == 2
    assert ent_rows["2026-01-19"]["entropy_norm"] == pytest.approx(1.0)
    assert ent_rows["2026-01-19"]["entropy_raw"] == pytest.approx(math.log2(2))

    # Sink dùng replace_scope + ledger committed
    cmds = "\n".join(client.commands)
    assert "ALTER TABLE file_week_metrics REPLACE PARTITION 202601" in cmds
    assert "ALTER TABLE repo_week_entropy REPLACE PARTITION 202601" in cmds
    assert "'committed'" in cmds

    # Quality metadata
    meta = json.loads(meta_path.read_text(encoding="utf-8"))
    assert meta["file_week"]["loc_zero"] == 1
    assert meta["file_week"]["loc_negative"] == 1
    assert meta["file_week"]["loc_null"] == 1
    assert meta["file_week"]["delete_ratio_null"] == 2
    assert meta["file_week"]["delete_ratio_max"] == pytest.approx(0.5)
    assert meta["entropy"]["zero_file_weeks"] == 1
    assert meta["entropy"]["single_file_weeks"] == 1


def test_metrics_job_skips_committed_batch_on_rerun(spark):
    rows = [_row()]
    client = FakeClickHouseClient(rows)
    config = MetricsJobConfig(
        input_source="clickhouse",
        repos=("r1",),
        source_version="2026-12-10T00:00:00Z",
    )
    first = run_metrics_job(spark, config, client_factory=lambda: client)
    assert first.skipped_tables == ()

    for table, batch_id in first.batch_ids.items():
        client.committed.add((batch_id, table))
    client.inserts.clear()

    second = run_metrics_job(spark, config, client_factory=lambda: client)
    assert set(second.skipped_tables) == {"file_week_metrics", "repo_week_entropy"}
    assert client.inserts == {}


def test_metrics_job_empty_input_returns_zero_without_sink_write(spark):
    client = FakeClickHouseClient([])
    result = run_metrics_job(
        spark,
        MetricsJobConfig(input_source="clickhouse", repos=("r1",)),
        client_factory=lambda: client,
    )
    assert result.file_week_rows == 0
    assert result.entropy_rows == 0
    assert client.inserts == {}


def test_metrics_job_rejects_invalid_input_negative_lines(spark):
    client = FakeClickHouseClient([_row(added_lines=-5)])
    with pytest.raises(MetricsValidationError):
        run_metrics_job(
            spark,
            MetricsJobConfig(input_source="clickhouse", repos=("r1",)),
            client_factory=lambda: client,
        )


def test_cli_rejects_non_monday_week():
    assert cli_main(["--start-week", "2026-01-06"]) == 2
