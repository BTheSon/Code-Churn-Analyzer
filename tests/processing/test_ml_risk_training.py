"""Unit test cho ML-03 (processing.ml.risk_trainer)."""

from __future__ import annotations

from datetime import date, timedelta
from pathlib import Path

import pytest

from processing.ml.artifact_store import FilesystemModelArtifactStore
from processing.ml.risk_trainer import (
    RiskTrainConfig,
    RiskTrainingError,
    precision_at_k,
    spearman_rank_correlation,
    train_risk_model,
)
from processing.spark import PROJECT_ROOT, create_spark_session


@pytest.fixture(scope="module")
def spark():
    session = create_spark_session(
        app_name="test-ml03-risk-training",
        driver_memory="1g",
        shuffle_partitions=2,
        master="local[2]",
        local_dir=PROJECT_ROOT / "data" / "_spark_tmp_test_ml03",
        warehouse_dir=PROJECT_ROOT / "data" / "_spark_warehouse_test_ml03",
    )
    yield session
    session.stop()


def _make_dataset_df(spark):
    base = date(2026, 1, 5)
    rows = []
    # Train: tuần 0..3, Buffer: tuần 4..7 (không đưa vào), Test: tuần 8..10
    for week_idx, split_name in [(0, "train"), (1, "train"), (2, "train"), (3, "train"), (8, "test"), (9, "test"), (10, "test")]:
        w = base + timedelta(days=7 * week_idx)
        for i in range(6):
            score_signal = i / 5.0
            label = 1 if i >= 4 else 0
            rows.append(
                {
                    "repo": "r1",
                    "week_start": w,
                    "file_path": f"f{i}.py",
                    "churn_rel": score_signal,
                    "churn_count": i + 1,
                    "entropy_contrib": score_signal * 0.5,
                    "n_authors": 1 + (i % 3),
                    "recent_bugfix_frequency": i if label == 1 else 0,
                    "label": label,
                    "label_complete": True,
                    "churn_rel_pr": score_signal,
                    "churn_count_pr": score_signal,
                    "entropy_contrib_pr": score_signal,
                    "n_authors_pr": score_signal,
                    "recent_bugfix_frequency_pr": score_signal,
                    "feature_version": 1,
                    "dataset_version": "ds_v1",
                    "churn_abs": float(10 * (i + 1)),
                    "split": split_name,
                }
            )
    # Thêm 1 dòng có feature NULL (phải bị skip theo DEC-27)
    rows.append(
        {
            "repo": "r1",
            "week_start": base,
            "file_path": "null_feat.py",
            "churn_rel": None,
            "churn_count": 1,
            "entropy_contrib": 0.1,
            "n_authors": 1,
            "recent_bugfix_frequency": 0,
            "label": 0,
            "label_complete": True,
            "churn_rel_pr": None,
            "churn_count_pr": 0.0,
            "entropy_contrib_pr": 0.0,
            "n_authors_pr": 0.0,
            "recent_bugfix_frequency_pr": 0.0,
            "feature_version": 1,
            "dataset_version": "ds_v1",
            "churn_abs": 1.0,
            "split": "train",
        }
    )
    return spark.createDataFrame(rows)


def test_train_risk_model_reproducible_and_eval_hooks(spark, tmp_path: Path) -> None:
    df = _make_dataset_df(spark)
    store = FilesystemModelArtifactStore(tmp_path / "models")
    report_path = tmp_path / "eval_report.json"

    cfg = RiskTrainConfig(max_iter=50, reg_param=0.01, seed=42, evaluation_report_path=report_path)
    r1 = train_risk_model(spark, df, store, cfg)
    r2 = train_risk_model(spark, df, store, RiskTrainConfig(max_iter=50, reg_param=0.01, seed=42))

    assert r1.model_version.startswith("risk_logistic-")
    assert r1.skipped_null_feature_rows == 1
    assert set(r1.coefficients) == {
        "churn_rel_pr",
        "churn_count_pr",
        "entropy_contrib_pr",
        "n_authors_pr",
        "recent_bugfix_frequency_pr",
    }
    for k in r1.coefficients:
        assert r1.coefficients[k] == pytest.approx(r2.coefficients[k], abs=1e-9)
    assert r1.intercept == pytest.approx(r2.intercept, abs=1e-9)

    assert report_path.is_file()
    test_eval = r1.evaluation["test"]
    assert test_eval["model"]["precision_at_10"]["precision"] > 0.5
    assert test_eval["baseline_churn_abs"] is not None


def test_precision_at_k_and_spearman_math() -> None:
    items = [
        ("r1", "2026-01-05", "a.py", 0.9, 1),
        ("r1", "2026-01-05", "b.py", 0.8, 0),
        ("r1", "2026-01-05", "c.py", 0.7, 1),
        ("r1", "2026-01-05", "d.py", 0.1, 0),
    ]
    p10 = precision_at_k(items, 10)
    assert p10["effective_k"] == 4
    assert p10["precision"] == pytest.approx(0.5)
    assert spearman_rank_correlation([1.0, 2.0, 3.0], [10.0, 20.0, 30.0]) == pytest.approx(1.0)


def test_leakage_and_empty_split_errors(spark, tmp_path: Path) -> None:
    df = _make_dataset_df(spark)
    store = FilesystemModelArtifactStore(tmp_path / "models")

    # Vi phạm leakage: cho tập test nằm ngay tuần sau tập train (cách 1 tuần < 4 tuần)
    leaky_df = df.filter("split = 'train'").unionByName(
        df.filter("split = 'train'").limit(3).withColumn("split", df["split"]).replace("train", "test", subset=["split"])
    )
    with pytest.raises(RiskTrainingError, match="leakage"):
        train_risk_model(spark, leaky_df, store)

    # Thiếu cột bắt buộc
    with pytest.raises(RiskTrainingError, match="thiếu cột"):
        train_risk_model(spark, df.drop("churn_rel_pr"), store)


def test_risk_trainer_cli_ignores_metadata_json_inside_parquet_dir(spark, tmp_path: Path) -> None:
    from processing.ml.risk_trainer_cli import main as trainer_main

    dataset_dir = tmp_path / "risk_ds"
    _make_dataset_df(spark).write.mode("overwrite").parquet(dataset_dir.as_posix())
    (dataset_dir / "_metadata.json").write_text('{"dataset_version": "ds_v1"}', encoding="utf-8")

    models_root = tmp_path / "models"
    exit_code = trainer_main(
        [
            "--dataset-path",
            str(dataset_dir),
            "--models-root",
            str(models_root),
            "--max-iter",
            "20",
        ]
    )
    assert exit_code == 0
    assert (models_root / "risk_logistic").is_dir()
