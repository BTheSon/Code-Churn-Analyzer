"""Unit test cho ML-02 (processing.ml.risk_dataset)."""

from __future__ import annotations

import json
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pytest

from processing.ml.risk_dataset import (
    RISK_DATASET_COLUMNS,
    RiskDatasetConfig,
    RiskDatasetError,
    build_risk_dataset_dataframe,
    run_risk_dataset_job,
)
from processing.spark import PROJECT_ROOT, create_spark_session


@pytest.fixture(scope="module")
def spark():
    session = create_spark_session(
        app_name="test-ml02-risk-dataset",
        driver_memory="1g",
        shuffle_partitions=2,
        master="local[2]",
        local_dir=PROJECT_ROOT / "data" / "_spark_tmp_test_ml02",
        warehouse_dir=PROJECT_ROOT / "data" / "_spark_warehouse_test_ml02",
    )
    yield session
    session.stop()


def _build_fixture_frames(spark):
    start = date(2026, 1, 5)  # Thứ Hai
    weeks = [start + timedelta(days=7 * i) for i in range(16)]

    metrics_rows = []
    for idx, w in enumerate(weeks):
        metrics_rows.append(
            {
                "repo": "r1",
                "week_start": w,
                "file_path": "a.py",
                "churn_abs": float(10 + idx),
                "churn_rel": 0.1 + 0.01 * idx,
                "churn_count": 1 + (idx % 3),
                "n_authors": 1 + (idx % 2),
                "entropy_contrib": 0.2,
            }
        )
        metrics_rows.append(
            {
                "repo": "r1",
                "week_start": w,
                "file_path": "b.py",
                "churn_abs": 5.0,
                "churn_rel": None if idx == 6 else 0.05,
                "churn_count": 1,
                "n_authors": 1,
                "entropy_contrib": 0.1,
            }
        )

    # Bugfix commits tại các tuần cụ thể để kiểm tra cửa sổ [W-4, W-1] và [W+1, W+4]:
    # - w[1]: c_w1 trên a.py (is_bugfix=True)
    # - w[3]: c_w3 trên a.py (is_bugfix=True)
    # - w[5]: c_w5 trên a.py (is_bugfix=True) -> nằm trong W=w[5], không được tính vào recent của w[5]!
    # - w[8]: c_w8 trên a.py (is_bugfix=True) -> là tương lai của w[5] (cách 3 tuần: W+3) -> label(w[5])=1
    changes_rows = [
        {
            "repo": "r1",
            "commit_hash": "c_w1",
            "file_path": "a.py",
            "committed_at": datetime.combine(weeks[1], datetime.min.time(), tzinfo=timezone.utc),
            "is_bugfix": None,  # Sẽ lấy từ commit_labels (DEC-24)
        },
        {
            "repo": "r1",
            "commit_hash": "c_w3",
            "file_path": "a.py",
            "committed_at": datetime.combine(weeks[3], datetime.min.time(), tzinfo=timezone.utc),
            "is_bugfix": True,
        },
        {
            "repo": "r1",
            "commit_hash": "c_w5",
            "file_path": "a.py",
            "committed_at": datetime.combine(weeks[5], datetime.min.time(), tzinfo=timezone.utc),
            "is_bugfix": True,
        },
        {
            "repo": "r1",
            "commit_hash": "c_w8",
            "file_path": "a.py",
            "committed_at": datetime.combine(weeks[8], datetime.min.time(), tzinfo=timezone.utc),
            "is_bugfix": True,
        },
        {
            "repo": "r1",
            "commit_hash": "c_null",
            "file_path": "b.py",
            "committed_at": datetime.combine(weeks[2], datetime.min.time(), tzinfo=timezone.utc),
            "is_bugfix": None,
        },
    ]
    labels_rows = [
        {"repo": "r1", "commit_hash": "c_w1", "is_bugfix": True},
    ]
    return (
        weeks,
        spark.createDataFrame(metrics_rows),
        spark.createDataFrame(changes_rows),
        spark.createDataFrame(labels_rows),
    )


def test_windows_anti_leakage_and_parquet_output(spark, tmp_path: Path) -> None:
    weeks, metrics_df, changes_df, labels_df = _build_fixture_frames(spark)

    metrics_dir = tmp_path / "metrics" / "file_week"
    cleaned_dir = tmp_path / "cleaned" / "file_changes"
    labels_dir = tmp_path / "labels" / "commit_labels"
    metrics_df.write.mode("overwrite").partitionBy("repo", "week_start").parquet(metrics_dir.as_posix())
    changes_df.write.mode("overwrite").parquet(cleaned_dir.as_posix())
    labels_df.write.mode("overwrite").partitionBy("repo").parquet(labels_dir.as_posix())

    cfg = RiskDatasetConfig(
        input_source="parquet",
        metrics_root=metrics_dir,
        cleaned_root=cleaned_dir,
        labels_root=labels_dir,
        output_root=tmp_path / "risk_ds",
        metadata_path=tmp_path / "risk_ds_meta.json",
        dataset_version="ds_test_001",
        train_end_week=weeks[4],
        test_start_week=weeks[8],
    )
    res = run_risk_dataset_job(spark, cfg)
    assert res.rows == 32
    assert res.incomplete_rows == 8  # 4 tuần cuối * 2 file
    assert res.complete_rows == 24
    assert res.null_bugfix_rows == 1  # c_null

    out_df = spark.read.parquet(res.output_path.as_posix())
    assert set(out_df.columns) >= set(RISK_DATASET_COLUMNS)

    by_key = {
        (r["week_start"], r["file_path"]): r
        for r in out_df.collect()
    }
    # Tuần w[5] của a.py: [W-4, W-1] = [w1..w4] chứa c_w1 và c_w3 (2 distinct commits); c_w5 không lọt vào!
    row_w5 = by_key[(weeks[5], "a.py")]
    assert row_w5["recent_bugfix_frequency"] == 2
    # Tương lai [w6..w9] có c_w8 -> label=1
    assert row_w5["label_complete"] is True
    assert row_w5["label"] == 1
    assert row_w5["split"] == "buffer"

    # Tuần w[6] của a.py: [w2..w5] chứa c_w3 và c_w5 (2 distinct commits); c_w1 đã ra ngoài cửa sổ!
    assert by_key[(weeks[6], "a.py")]["recent_bugfix_frequency"] == 2

    # 4 tuần cuối thiếu cửa sổ tương lai -> label_complete=False, label=None
    for idx in range(12, 16):
        assert by_key[(weeks[idx], "a.py")]["label_complete"] is False
        assert by_key[(weeks[idx], "a.py")]["label"] is None
        assert by_key[(weeks[idx], "a.py")]["split"] == "incomplete"

    # b.py tuần w[6] có churn_rel=None -> churn_rel_pr=None
    assert by_key[(weeks[6], "b.py")]["churn_rel_pr"] is None

    meta = json.loads((tmp_path / "risk_ds_meta.json").read_text(encoding="utf-8"))
    assert meta["dataset_version"] == "ds_test_001"
    assert meta["null_bugfix_rows"] == 1
    assert meta["null_feature_rows"] >= 1


def test_temporal_split_buffer_violation_raises(spark) -> None:
    weeks, metrics_df, changes_df, labels_df = _build_fixture_frames(spark)
    bad_cfg = RiskDatasetConfig(
        train_end_week=weeks[4],
        test_start_week=weeks[5],  # Vi phạm buffer 4 tuần!
    )
    with pytest.raises(RiskDatasetError, match="buffer"):
        build_risk_dataset_dataframe(metrics_df, changes_df, bad_cfg, commit_labels_df=labels_df)
