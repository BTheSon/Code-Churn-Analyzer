"""ML-03 — Huấn luyện Logistic Regression cho mô hình rủi ro (Spark MLlib).

Đầu vào: dataset ML-02 (có các cột *_pr, label, label_complete, split).
Đầu ra: artifact JSON thuần qua ModelArtifactStore (DEC-19) và evaluation hooks
(Precision@10/20, Spearman rank correlation, baseline churn_abs).
"""

from __future__ import annotations

import json
import logging
import math
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Sequence

from pyspark.ml.classification import LogisticRegression
from pyspark.ml.feature import VectorAssembler
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from .artifact_store import FilesystemModelArtifactStore, ModelArtifactStore
from .percent_rank import RISK_FEATURE_PR_COLUMNS

LOGGER = logging.getLogger("processing.ml.risk_trainer")

MODEL_TYPE = "risk_logistic"
FEATURE_VERSION = 1

REQUIRED_TRAIN_COLUMNS: tuple[str, ...] = (
    "repo",
    "week_start",
    "file_path",
    *RISK_FEATURE_PR_COLUMNS,
    "label",
    "label_complete",
    "split",
)


class RiskTrainingError(RuntimeError):
    """Lỗi dữ liệu hoặc huấn luyện của mô hình rủi ro ML-03."""


@dataclass(frozen=True)
class RiskTrainConfig:
    """Cấu hình huấn luyện Risk Model."""

    max_iter: int = 100
    reg_param: float = 0.01
    elastic_net_param: float = 0.0
    label_window_weeks: int = 4
    feature_version: int = FEATURE_VERSION
    percent_rank_policy: str = "average"
    count_mode: str = "distinct_commits"
    seed: int = 42
    model_version: str | None = None
    evaluation_report_path: Path | None = None


@dataclass(frozen=True)
class RiskTrainResult:
    """Kết quả huấn luyện kèm artifact version và evaluation hooks."""

    model_version: str
    artifact_dir: Path
    train_rows: int
    val_rows: int
    test_rows: int
    skipped_null_feature_rows: int
    coefficients: dict[str, float]
    intercept: float
    train_window: tuple[str, str]
    evaluation: dict[str, Any]


def _sigmoid(z: float) -> float:
    if z >= 0:
        return 1.0 / (1.0 + math.exp(-z))
    exp_z = math.exp(z)
    return exp_z / (1.0 + exp_z)


def _average_ranks(values: Sequence[float]) -> list[float]:
    n = len(values)
    indexed = sorted(enumerate(values), key=lambda item: item[1])
    ranks = [0.0] * n
    i = 0
    while i < n:
        j = i + 1
        while j < n and indexed[j][1] == indexed[i][1]:
            j += 1
        avg_rank = (i + 1 + j) / 2.0
        for k in range(i, j):
            ranks[indexed[k][0]] = avg_rank
        i = j
    return ranks


def spearman_rank_correlation(xs: Sequence[float], ys: Sequence[float]) -> float | None:
    """Tính hệ số tương quan hạng Spearman (xử lý đồng hạng bằng average rank)."""

    if len(xs) != len(ys) or len(xs) < 2:
        return None
    rx = _average_ranks(xs)
    ry = _average_ranks(ys)
    mean_x = sum(rx) / len(rx)
    mean_y = sum(ry) / len(ry)
    num = sum((a - mean_x) * (b - mean_y) for a, b in zip(rx, ry))
    den_x = math.sqrt(sum((a - mean_x) ** 2 for a in rx))
    den_y = math.sqrt(sum((b - mean_y) ** 2 for b in ry))
    if den_x == 0.0 or den_y == 0.0:
        return None
    return num / (den_x * den_y)


def precision_at_k(
    items: Sequence[tuple[str, str, str, float, int]],
    k: int,
) -> dict[str, Any]:
    """Tính Precision@K trên danh sách (repo, week_start, file_path, score, label)."""

    if k <= 0:
        raise ValueError(f"k phải dương, nhận {k}")
    if not items:
        return {"k": k, "effective_k": 0, "positives": 0, "precision": 0.0}

    ordered = sorted(
        items,
        key=lambda r: (-r[3], r[0], r[1], r[2]),
    )
    eff_k = min(k, len(ordered))
    top_k = ordered[:eff_k]
    positives = sum(int(row[4]) for row in top_k)
    return {
        "k": k,
        "effective_k": eff_k,
        "positives": positives,
        "precision": positives / float(eff_k),
    }


def evaluate_risk_predictions(
    df: DataFrame,
    *,
    coefficients: dict[str, float],
    intercept: float,
) -> dict[str, Any]:
    """Evaluation hook trên tập test/validation: Precision@10/20, Spearman, baseline churn_abs."""

    has_churn_abs = "churn_abs" in df.columns
    z_expr = F.lit(intercept)
    for col_name in RISK_FEATURE_PR_COLUMNS:
        z_expr = z_expr + F.lit(float(coefficients[col_name])) * F.col(col_name)

    scored = df.withColumn(
        "_risk_score",
        F.when(z_expr >= 0, F.lit(1.0) / (F.lit(1.0) + F.exp(-z_expr))).otherwise(
            F.exp(z_expr) / (F.lit(1.0) + F.exp(z_expr))
        ),
    )

    select_cols = ["repo", "week_start", "file_path", "_risk_score", "label"]
    if has_churn_abs:
        select_cols.append("churn_abs")

    rows = scored.select(*select_cols).collect()
    if not rows:
        return {"rows": 0, "model": {}, "baseline_churn_abs": None}

    model_items = [
        (
            str(r["repo"]),
            str(r["week_start"]),
            str(r["file_path"]),
            float(r["_risk_score"]),
            int(r["label"]),
        )
        for r in rows
    ]
    model_scores = [item[3] for item in model_items]
    labels = [float(item[4]) for item in model_items]

    report: dict[str, Any] = {
        "rows": len(rows),
        "positive_rate": sum(labels) / float(len(labels)),
        "model": {
            "precision_at_10": precision_at_k(model_items, 10),
            "precision_at_20": precision_at_k(model_items, 20),
            "spearman_vs_label": spearman_rank_correlation(model_scores, labels),
        },
        "baseline_churn_abs": None,
    }

    if has_churn_abs and all(r["churn_abs"] is not None for r in rows):
        base_items = [
            (
                str(r["repo"]),
                str(r["week_start"]),
                str(r["file_path"]),
                float(r["churn_abs"]),
                int(r["label"]),
            )
            for r in rows
        ]
        base_scores = [item[3] for item in base_items]
        report["baseline_churn_abs"] = {
            "precision_at_10": precision_at_k(base_items, 10),
            "precision_at_20": precision_at_k(base_items, 20),
            "spearman_vs_label": spearman_rank_correlation(base_scores, labels),
            "spearman_vs_model": spearman_rank_correlation(model_scores, base_scores),
        }

    return report


def _validate_and_filter_dataset(df: DataFrame) -> tuple[DataFrame, int]:
    missing = [col for col in REQUIRED_TRAIN_COLUMNS if col not in df.columns]
    if missing:
        raise RiskTrainingError(f"Dataset ML-02 thiếu cột bắt buộc: {missing}")

    complete_df = df.filter(
        (F.col("label_complete") == F.lit(True)) & F.col("label").isNotNull()
    )
    non_null_cond = None
    for feat in RISK_FEATURE_PR_COLUMNS:
        cond = F.col(feat).isNotNull()
        non_null_cond = cond if non_null_cond is None else (non_null_cond & cond)

    assert non_null_cond is not None
    total_complete = complete_df.count()
    valid_df = complete_df.filter(non_null_cond).withColumn(
        "week_start", F.col("week_start").cast("date")
    )
    valid_count = valid_df.count()
    skipped = total_complete - valid_count
    if skipped > 0:
        LOGGER.info(
            "Bỏ qua %d dòng thiếu feature *_pr (NULL) trước khi train theo DEC-27.",
            skipped,
        )
    return valid_df, int(skipped)


def _check_split_leakage(
    train_df: DataFrame,
    val_df: DataFrame,
    test_df: DataFrame,
    label_window_weeks: int,
) -> tuple[str, str]:
    buffer_days = label_window_weeks * 7
    tr_bounds = train_df.agg(
        F.min("week_start").alias("min_w"),
        F.max("week_start").alias("max_w"),
        F.count("*").alias("cnt"),
    ).first()
    te_bounds = test_df.agg(
        F.min("week_start").alias("min_w"),
        F.count("*").alias("cnt"),
    ).first()

    if tr_bounds is None or int(tr_bounds["cnt"] or 0) == 0:
        raise RiskTrainingError("Tập train rỗng sau khi lọc")
    if te_bounds is None or int(te_bounds["cnt"] or 0) == 0:
        raise RiskTrainingError("Tập test rỗng sau khi lọc")

    tr_max = tr_bounds["max_w"]
    te_min = te_bounds["min_w"]
    if te_min < tr_max + timedelta(days=buffer_days):
        raise RiskTrainingError(
            f"Phát hiện temporal leakage: test_min={te_min} < train_max + {buffer_days}d ({tr_max})"
        )

    if val_df.limit(1).count() > 0:
        val_bounds = val_df.agg(
            F.min("week_start").alias("min_w"),
            F.max("week_start").alias("max_w"),
        ).first()
        assert val_bounds is not None
        if val_bounds["min_w"] < tr_max + timedelta(days=buffer_days):
            raise RiskTrainingError("Vi phạm buffer 4 tuần giữa train và validation")
        if te_min < val_bounds["max_w"] + timedelta(days=buffer_days):
            raise RiskTrainingError("Vi phạm buffer 4 tuần giữa validation và test")

    return tr_bounds["min_w"].isoformat(), tr_max.isoformat()


def train_risk_model(
    spark: SparkSession,
    dataset_df: DataFrame,
    store: ModelArtifactStore,
    config: RiskTrainConfig | None = None,
) -> RiskTrainResult:
    """Huấn luyện Logistic Regression trên 5 feature *_pr và lưu qua ModelArtifactStore."""

    cfg = config or RiskTrainConfig()
    valid_df, skipped_null = _validate_and_filter_dataset(dataset_df)

    train_df = valid_df.filter(F.col("split") == "train")
    val_df = valid_df.filter(F.col("split") == "validation")
    test_df = valid_df.filter(F.col("split") == "test")

    train_window = _check_split_leakage(
        train_df, val_df, test_df, cfg.label_window_weeks
    )

    counts = {
        int(r["label"]): int(r["count"])
        for r in train_df.groupBy("label").count().collect()
    }
    if 0 not in counts or 1 not in counts:
        raise RiskTrainingError(
            f"Tập train cần cả nhãn 0 và 1 để tính inverse class weight; hiện tại: {counts}"
        )
    total_tr = counts[0] + counts[1]
    w0 = total_tr / (2.0 * counts[0])
    w1 = total_tr / (2.0 * counts[1])

    weighted_train = train_df.withColumn(
        "class_weight",
        F.when(F.col("label") == 1, F.lit(w1)).otherwise(F.lit(w0)),
    )

    assembler = VectorAssembler(
        inputCols=list(RISK_FEATURE_PR_COLUMNS),
        outputCol="features_vec",
        handleInvalid="error",
    )
    assembled_train = assembler.transform(weighted_train)

    lr = LogisticRegression(
        featuresCol="features_vec",
        labelCol="label",
        weightCol="class_weight",
        maxIter=cfg.max_iter,
        regParam=cfg.reg_param,
        elasticNetParam=cfg.elastic_net_param,
        standardization=False,
    )
    lr_model = lr.fit(assembled_train)

    coef_list = [float(v) for v in lr_model.coefficients.toArray().tolist()]
    coefficients = dict(zip(RISK_FEATURE_PR_COLUMNS, coef_list))
    intercept = float(lr_model.intercept)

    now = datetime.now(timezone.utc)
    trained_at = now.strftime("%Y-%m-%dT%H:%M:%SZ")

    eval_report: dict[str, Any] = {
        "test": evaluate_risk_predictions(
            test_df, coefficients=coefficients, intercept=intercept
        ),
        "validation": (
            evaluate_risk_predictions(
                val_df, coefficients=coefficients, intercept=intercept
            )
            if val_df.limit(1).count() > 0
            else None
        ),
        "note": "Chỉ là evaluation hook; ngưỡng chất lượng thuộc Stage 3 (DEC-03).",
    }

    artifact_payload = {
        "trained_at": trained_at,
        "feature_version": cfg.feature_version,
        "features": list(RISK_FEATURE_PR_COLUMNS),
        "coefficients": coefficients,
        "intercept": intercept,
        "train_window": list(train_window),
        "label_window_weeks": cfg.label_window_weeks,
        "class_weight": "inverse_frequency",
        "percent_rank_policy": cfg.percent_rank_policy,
        "count_mode": cfg.count_mode,
        "hyperparams": {
            "max_iter": cfg.max_iter,
            "reg_param": cfg.reg_param,
            "elastic_net_param": cfg.elastic_net_param,
            "seed": cfg.seed,
        },
    }
    metadata_fields = {
        "trained_at": trained_at,
        "feature_version": cfg.feature_version,
        "features": list(RISK_FEATURE_PR_COLUMNS),
        "train_window": list(train_window),
        "threshold": None,
        "label_window_weeks": cfg.label_window_weeks,
        "class_weight": "inverse_frequency",
        "percent_rank_policy": cfg.percent_rank_policy,
        "seed": cfg.seed,
        "evaluation": eval_report,
    }
    saved = store.save(
        MODEL_TYPE,
        artifact_payload,
        metadata_fields,
        model_version=cfg.model_version,
        now=now,
    )

    if cfg.evaluation_report_path is not None:
        cfg.evaluation_report_path.parent.mkdir(parents=True, exist_ok=True)
        cfg.evaluation_report_path.write_text(
            json.dumps(eval_report, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )

    return RiskTrainResult(
        model_version=saved.metadata.model_version,
        artifact_dir=saved.directory,
        train_rows=total_tr,
        val_rows=val_df.count(),
        test_rows=test_df.count(),
        skipped_null_feature_rows=skipped_null,
        coefficients=coefficients,
        intercept=intercept,
        train_window=train_window,
        evaluation=eval_report,
    )
