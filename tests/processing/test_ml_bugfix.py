"""Unit test cho ML-01 (processing.ml.bugfix_classifier)."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from processing.ml.artifact_store import ArtifactError, FilesystemModelArtifactStore
from processing.ml.bugfix_classifier import (
    DEFAULT_WEAK_KEYWORDS,
    BugfixClassifier,
    BugfixModelError,
    BugfixTrainConfig,
    _build_stopwords,
    _featurize_tokens,
    evaluate_bugfix_predictions,
    normalize_commit_message_col,
    train_bugfix_classifier,
    write_commit_labels_parquet,
)
from processing.spark import PROJECT_ROOT, create_spark_session


@pytest.fixture(scope="module")
def spark():
    session = create_spark_session(
        app_name="test-ml01-bugfix",
        driver_memory="1g",
        shuffle_partitions=2,
        master="local[2]",
        local_dir=PROJECT_ROOT / "data" / "_spark_tmp_test_ml01",
        warehouse_dir=PROJECT_ROOT / "data" / "_spark_warehouse_test_ml01",
    )
    yield session
    session.stop()


def _make_commits_df(spark):
    base = datetime(2026, 1, 1, 10, 0, tzinfo=timezone.utc)
    records = [
        ("r1", "c01", base + timedelta(days=0), "Fix crash in parser", "Handle null pointer #123 a1b2c3d4"),
        ("r1", "c02", base + timedelta(days=1), "Add README documentation", "Explain setup steps"),
        ("r1", "c03", base + timedelta(days=2), "Bug in auth middleware", "Token expired unexpectedly"),
        ("r1", "c04", base + timedelta(days=3), "Refactor storage layout", "Clean module structure"),
        ("r1", "c05", base + timedelta(days=4), "Hotfix memory leak", "Release buffer after read"),
        ("r1", "c06", base + timedelta(days=5), "Implement CLI flag", "Support verbose logging"),
        ("r1", "c07", base + timedelta(days=6), "Fix race condition", "Lock queue during flush"),
        ("r1", "c08", base + timedelta(days=7), "Update dependency versions", "Bump yaml package"),
        ("r1", "c09", base + timedelta(days=8), "Defect in date parser", "Avoid invalid timezone offset"),
        ("r1", "c10", base + timedelta(days=9), "Add unit test suite", "Cover edge cases"),
        ("r1", "c11", base + timedelta(days=10), "Fixing timeout crash", "Retry socket connection"),
        ("r1", "c12", base + timedelta(days=11), "Format code style", "Apply lint rules"),
    ]
    rows = [
        {
            "repo_id": repo,
            "commit_hash": h,
            "committed_at": dt,
            "subject": subj,
            "body": body,
        }
        for repo, h, dt, subj, body in records
    ]
    return spark.createDataFrame(rows)


def test_normalization_and_keyword_exclusion(spark) -> None:
    df = spark.createDataFrame(
        [
            {"subject": "Fix crash #456 in a1b2c3d4", "body": "Resolve bug gh-78 memory leak!"},
            {"subject": "crash", "body": "resolve memory leak"},
        ]
    )
    norm_rows = df.select(normalize_commit_message_col().alias("norm")).collect()
    assert norm_rows[0]["norm"] == "fix crash in resolve bug memory leak"

    stopwords = _build_stopwords(DEFAULT_WEAK_KEYWORDS)
    featured = _featurize_tokens(df, stopwords=stopwords, hash_dimension=256).collect()

    tokens_first = featured[0]["filtered_tokens"]
    for kw in DEFAULT_WEAK_KEYWORDS:
        assert kw not in tokens_first
    assert featured[0]["tf"] == featured[1]["tf"]


def test_train_save_load_infer_and_empty_message(spark, tmp_path: Path) -> None:
    commits = _make_commits_df(spark)
    store = FilesystemModelArtifactStore(tmp_path / "models")
    cfg = BugfixTrainConfig(hash_dimension=256, max_iter=30, reg_param=0.01, seed=7)

    result = train_bugfix_classifier(spark, commits, store, cfg)
    assert result.train_rows > 0
    assert result.test_rows > 0
    assert result.model_version.startswith("bugfix_logistic_tfidf-")
    assert "precision" in result.test_metrics

    classifier = BugfixClassifier.load(store, result.model_version)
    preds = classifier.classify_dataframe(commits)
    rows = preds.collect()
    assert len(rows) == commits.count()
    for row in rows:
        assert 0.0 <= row["probability"] <= 1.0
        assert isinstance(row["is_bugfix"], bool)
        assert row["model_version"] == result.model_version

    # Message rỗng -> probability=0.0, is_bugfix=False
    empty_res = classifier.classify("", spark=spark)
    assert empty_res["is_bugfix"] is False
    assert empty_res["probability"] == 0.0

    # Xuất Parquet commit_labels theo DEC-24
    labels_dir = write_commit_labels_parquet(preds, tmp_path / "commit_labels")
    loaded_labels = spark.read.parquet(labels_dir.as_posix())
    assert set(loaded_labels.columns) >= {
        "repo",
        "commit_hash",
        "committed_at",
        "is_bugfix",
        "probability",
        "model_version",
        "updated_at",
    }
    assert loaded_labels.count() == commits.count()


def test_reproducibility_and_error_cases(spark, tmp_path: Path) -> None:
    commits = _make_commits_df(spark)
    store = FilesystemModelArtifactStore(tmp_path / "models")
    cfg = BugfixTrainConfig(hash_dimension=128, max_iter=20, seed=123)

    r1 = train_bugfix_classifier(spark, commits, store, cfg)
    r2 = train_bugfix_classifier(spark, commits, store, cfg)
    a1 = store.load("bugfix_logistic_tfidf", r1.model_version).payload
    a2 = store.load("bugfix_logistic_tfidf", r2.model_version).payload
    assert a1["coefficients"] == pytest.approx(a2["coefficients"], abs=1e-9)
    assert a1["intercept"] == pytest.approx(a2["intercept"], abs=1e-9)

    # Tập chỉ có 1 lớp nhãn -> BugfixModelError
    single_class = commits.limit(1)
    with pytest.raises(BugfixModelError):
        train_bugfix_classifier(spark, single_class, store, cfg)

    # Infer thiếu artifact -> ArtifactError
    with pytest.raises(ArtifactError):
        BugfixClassifier.load(store, "bugfix_logistic_tfidf-20261212-999")


def test_evaluate_bugfix_predictions_hook(spark) -> None:
    df = spark.createDataFrame(
        [
            {"train_label": 1, "is_bugfix": True},
            {"train_label": 1, "is_bugfix": False},
            {"train_label": 0, "is_bugfix": True},
            {"train_label": 0, "is_bugfix": False},
        ]
    )
    metrics = evaluate_bugfix_predictions(df)
    assert metrics["precision"] == pytest.approx(0.5)
    assert metrics["recall"] == pytest.approx(0.5)
    assert metrics["f1"] == pytest.approx(0.5)
