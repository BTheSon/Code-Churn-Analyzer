"""Unit test cho ML-04 (processing.ml.risk_inference)."""

from __future__ import annotations

import math
import re
from datetime import date, datetime, timezone
from pathlib import Path

import pytest

from processing.ml.artifact_store import FilesystemModelArtifactStore
from processing.ml.percent_rank import RISK_FEATURE_PR_COLUMNS
from processing.ml.risk_inference import (
    FILE_WEEK_RISK_COLUMNS,
    RiskInferenceConfig,
    RiskInferenceError,
    run_risk_inference_job,
    score_risk_dataframe,
)
from processing.spark import PROJECT_ROOT, create_spark_session
from tools.ch_sync import run_sync


@pytest.fixture(scope="module")
def spark():
    session = create_spark_session(
        app_name="test-ml04-risk-inference",
        driver_memory="1g",
        shuffle_partitions=2,
        master="local[2]",
        local_dir=PROJECT_ROOT / "data" / "_spark_tmp_test_ml04",
        warehouse_dir=PROJECT_ROOT / "data" / "_spark_warehouse_test_ml04",
    )
    yield session
    session.stop()


class FakeClickHouseClient:
    def __init__(self, metrics_rows: list[dict], changes_rows: list[dict]) -> None:
        self.metrics_rows = list(metrics_rows)
        self.changes_rows = list(changes_rows)
        self.commands: list[str] = []
        self.inserts: dict[str, list[dict]] = {}
        self.committed: set[tuple[str, str]] = set()

    def command(self, sql: str) -> dict[str, str]:
        self.commands.append(sql)
        return {}

    def query(self, sql: str) -> list[dict]:
        if "FROM file_week_metrics FINAL" in sql:
            return list(self.metrics_rows)
        if "FROM file_changes FINAL" in sql:
            return list(self.changes_rows)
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
                        "rows_written": "2",
                        "source_version": "2026-12-12 00:00:00.000",
                    }
                ]
            return []
        return []

    def insert_rows(self, table: str, columns, rows) -> int:
        bucket = self.inserts.setdefault(table, [])
        bucket.extend(dict(r) for r in rows)
        if table == "_sync_ledger":
            for r in rows:
                if r.get("status") == "committed":
                    self.committed.add((str(r["batch_id"]), str(r["target_table"])))
        return len(rows)


def _save_risk_artifact(store: FilesystemModelArtifactStore) -> str:
    coefs = {col: 0.4 for col in RISK_FEATURE_PR_COLUMNS}
    saved = store.save(
        "risk_logistic",
        {
            "feature_version": 1,
            "features": list(RISK_FEATURE_PR_COLUMNS),
            "coefficients": coefs,
            "intercept": -1.0,
            "percent_rank_policy": "average",
            "count_mode": "distinct_commits",
        },
        {
            "trained_at": "2026-12-12T00:00:00Z",
            "feature_version": 1,
            "features": list(RISK_FEATURE_PR_COLUMNS),
            "train_window": ["2026-01-05", "2026-02-02"],
            "threshold": None,
        },
    )
    return saved.metadata.model_version


def test_score_math_and_skip_null_feature(spark) -> None:
    w = date(2026, 2, 2)
    metrics_df = spark.createDataFrame(
        [
            {"repo": "r1", "week_start": w, "file_path": "low.py", "churn_rel": 0.1, "churn_count": 1, "n_authors": 1, "entropy_contrib": 0.1},
            {"repo": "r1", "week_start": w, "file_path": "high.py", "churn_rel": 0.9, "churn_count": 5, "n_authors": 3, "entropy_contrib": 0.5},
            {"repo": "r1", "week_start": w, "file_path": "null.py", "churn_rel": None, "churn_count": 1, "n_authors": 1, "entropy_contrib": 0.1},
        ]
    )
    changes_df = spark.createDataFrame(
        [
            {"repo": "r1", "commit_hash": "c_prev", "file_path": "high.py", "committed_at": datetime(2026, 1, 19, 10, 0, tzinfo=timezone.utc), "is_bugfix": True},
        ]
    )
    coefs = {col: 0.4 for col in RISK_FEATURE_PR_COLUMNS}
    scored_df, skipped, _ = score_risk_dataframe(
        metrics_df,
        changes_df,
        coefficients=coefs,
        intercept=-1.0,
        model_version="risk_logistic-20261212-001",
    )
    assert skipped == 1
    rows = {r["file_path"]: r for r in scored_df.collect()}
    assert set(rows) == {"low.py", "high.py"}
    assert tuple(scored_df.columns) == FILE_WEEK_RISK_COLUMNS

    # low.py đồng hạng với null.py ở 4 cột non-null -> *_pr = 0.25 (trừ churn_rel_pr = 0.0)
    # z = -1.0 + 4 * (0.4 * 0.25) = -0.6 -> sigmoid(-0.6)
    expected_low = 1.0 / (1.0 + math.exp(0.6))
    assert rows["low.py"]["risk_score"] == pytest.approx(expected_low, abs=1e-9)
    assert 0.0 <= rows["high.py"]["risk_score"] <= 1.0
    assert rows["high.py"]["risk_score"] > rows["low.py"]["risk_score"]


def test_clickhouse_sink_idempotent_and_parquet_ch_sync_compat(spark, tmp_path: Path) -> None:
    models_root = tmp_path / "models"
    store = FilesystemModelArtifactStore(models_root)
    version = _save_risk_artifact(store)

    metrics_rows = [
        {"repo": "r1", "week_start": "2026-02-02", "file_path": "a.py", "churn_rel": 0.2, "churn_count": 2, "n_authors": 1, "entropy_contrib": 0.2},
        {"repo": "r1", "week_start": "2026-02-02", "file_path": "b.py", "churn_rel": 0.8, "churn_count": 4, "n_authors": 2, "entropy_contrib": 0.4},
    ]
    changes_rows = [
        {"repo": "r1", "commit_hash": "c_w_minus2", "file_path": "b.py", "committed_at": "2026-01-19 10:00:00", "is_bugfix": True},
    ]
    fake_ch = FakeClickHouseClient(metrics_rows, changes_rows)
    parquet_out = tmp_path / "data" / "metrics"

    cfg = RiskInferenceConfig(
        input_source="clickhouse",
        models_root=models_root,
        model_version=version,
        repos=("r1",),
        start_week=date(2026, 2, 2),
        end_week=date(2026, 2, 2),
        write_clickhouse=True,
        output_parquet_root=parquet_out,
        metadata_path=tmp_path / "ml04_meta.json",
        source_version="2026-12-12T10:00:00Z",
    )

    res1 = run_risk_inference_job(spark, cfg, store=store, client_factory=lambda: fake_ch)
    assert res1.scored_rows == 2
    assert res1.skipped_sink is False
    assert res1.batch_id is not None
    assert len(fake_ch.inserts["file_week_risk_staging"]) == 2
    assert any("REPLACE PARTITION 202602 FROM file_week_risk_staging" in cmd for cmd in fake_ch.commands)

    # Giả lập ledger đã commit từ lần chạy 1; lần chạy 2 cùng source_version -> ledger skip
    fake_ch.committed.add((res1.batch_id, "file_week_risk"))
    res2 = run_risk_inference_job(spark, cfg, store=store, client_factory=lambda: fake_ch)
    assert res2.skipped_sink is True
    assert len(fake_ch.inserts["file_week_risk_staging"]) == 2

    # Tương thích registry SYNC-01 cho dataset risk (dry-run)
    report = run_sync(
        dataset="risk",
        source_version="2026-12-12T10:00:00Z",
        dry_run=True,
        root=tmp_path,
    )
    assert len(report.plans) == 1
    assert report.plans[0].total_rows == 2


def test_missing_artifact_raises(spark, tmp_path: Path) -> None:
    cfg = RiskInferenceConfig(
        input_source="parquet",
        models_root=tmp_path / "empty_models",
        write_clickhouse=False,
    )
    with pytest.raises(RiskInferenceError, match="artifact"):
        run_risk_inference_job(spark, cfg)
