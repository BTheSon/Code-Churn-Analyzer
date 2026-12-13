"""ML-01 — Bugfix Classifier (TF-IDF + Logistic Regression trên Spark MLlib).

Quy trình theo contracts/model-contract.md §2:
1. Chuẩn hóa commit message (subject + body): lowercase, xóa issue ref (#123),
   xóa mã commit hex, bỏ ký tự đặc biệt.
2. Sinh nhãn yếu từ từ khóa (fix, bug, ...) nếu chưa có nhãn sẵn.
3. Loại toàn bộ từ khóa tạo nhãn yếu khỏi danh sách token trước HashingTF.
4. Chia train/validation/test theo thời gian (committed_at), không random.
5. Huấn luyện HashingTF -> IDF -> LogisticRegression với class weight.
6. Lưu artifact JSON thuần qua ModelArtifactStore (DEC-19) và xuất nhãn Parquet
   ra data/labels/commit_labels (DEC-24).
"""

from __future__ import annotations

import logging
import math
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable, Sequence

from pyspark.ml.classification import LogisticRegression
from pyspark.ml.feature import IDF, HashingTF, RegexTokenizer, StopWordsRemover
from pyspark.ml.linalg import Vector
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType

from .artifact_store import (
    ArtifactError,
    FilesystemModelArtifactStore,
    ModelArtifactStore,
    SavedArtifact,
)

LOGGER = logging.getLogger("processing.ml.bugfix")

MODEL_TYPE = "bugfix_logistic_tfidf"
FEATURE_VERSION = 1

DEFAULT_WEAK_KEYWORDS: tuple[str, ...] = (
    "fix",
    "fixes",
    "fixed",
    "fixing",
    "bug",
    "bugs",
    "bugfix",
    "bugfixes",
    "hotfix",
    "hotfixes",
    "defect",
    "defects",
)


class BugfixModelError(RuntimeError):
    """Lỗi dữ liệu hoặc huấn luyện/suy luận của Bugfix Classifier."""


@dataclass(frozen=True)
class BugfixTrainConfig:
    """Cấu hình huấn luyện Bugfix Classifier."""

    weak_label_keywords: tuple[str, ...] = DEFAULT_WEAK_KEYWORDS
    exclude_keywords_from_features: tuple[str, ...] = DEFAULT_WEAK_KEYWORDS
    hash_dimension: int = 1024
    min_doc_freq: int = 1
    threshold: float = 0.5
    max_iter: int = 50
    reg_param: float = 0.01
    train_ratio: float = 0.7
    val_ratio: float = 0.15
    train_end: datetime | None = None
    val_end: datetime | None = None
    seed: int = 42
    model_version: str | None = None


@dataclass(frozen=True)
class BugfixTrainResult:
    """Kết quả huấn luyện kèm evaluation hook trên tập validation/test."""

    model_version: str
    artifact_dir: Path
    train_rows: int
    val_rows: int
    test_rows: int
    val_metrics: dict[str, float]
    test_metrics: dict[str, float]
    train_window: tuple[str, str]


def normalize_commit_message_col(subject_col: str = "subject", body_col: str = "body") -> Column:
    """Chuẩn hóa commit message: lowercase, bỏ #123, bỏ SHA hex, bỏ ký tự đặc biệt."""

    raw = F.lower(
        F.concat_ws(
            " ",
            F.coalesce(F.col(subject_col).cast("string"), F.lit("")),
            F.coalesce(F.col(body_col).cast("string"), F.lit("")),
        )
    )
    no_issues = F.regexp_replace(raw, r"(?:#|gh-)\d+\b", " ")
    no_hashes = F.regexp_replace(no_issues, r"\b[0-9a-f]{7,40}\b", " ")
    alnum_only = F.regexp_replace(no_hashes, r"[^a-z0-9\s]+", " ")
    collapsed = F.trim(F.regexp_replace(alnum_only, r"\s+", " "))
    return collapsed


def _keyword_regex(keywords: Sequence[str]) -> str:
    cleaned = [kw.strip().lower() for kw in keywords if kw.strip()]
    if not cleaned:
        raise BugfixModelError("Danh sách weak_label_keywords không được rỗng")
    escaped = "|".join(sorted({kw for kw in cleaned}))
    return rf"\b(?:{escaped})\b"


def _build_stopwords(exclude_keywords: Sequence[str]) -> list[str]:
    base = set(StopWordsRemover.loadDefaultStopWords("english"))
    excluded = {kw.strip().lower() for kw in exclude_keywords if kw.strip()}
    return sorted(base | excluded)


def _resolve_time_col(df: DataFrame) -> str:
    if "committed_at" in df.columns:
        return "committed_at"
    if "author_date" in df.columns:
        return "author_date"
    raise BugfixModelError("Dataset commits thiếu cột committed_at/author_date")


def _resolve_repo_col(df: DataFrame) -> str:
    if "repo_id" in df.columns:
        return "repo_id"
    if "repo" in df.columns:
        return "repo"
    raise BugfixModelError("Dataset commits thiếu cột repo_id/repo")


def _temporal_split(
    df: DataFrame,
    time_col: str,
    config: BugfixTrainConfig,
) -> tuple[DataFrame, DataFrame, DataFrame, tuple[str, str]]:
    total = df.count()
    if total == 0:
        raise BugfixModelError("Tập dữ liệu huấn luyện rỗng")

    ts_df = df.withColumn("_ts_epoch", F.col(time_col).cast("timestamp").cast("double"))
    if ts_df.filter(F.col("_ts_epoch").isNull()).limit(1).count() > 0:
        raise BugfixModelError(f"Có bản ghi thiếu thời gian hợp lệ ở cột {time_col}")

    if config.train_end is not None:
        train_end_epoch = config.train_end.astimezone(timezone.utc).timestamp()
        train_df = ts_df.filter(F.col("_ts_epoch") <= F.lit(train_end_epoch))
        rem_df = ts_df.filter(F.col("_ts_epoch") > F.lit(train_end_epoch))
        if config.val_end is not None:
            val_end_epoch = config.val_end.astimezone(timezone.utc).timestamp()
            val_df = rem_df.filter(F.col("_ts_epoch") <= F.lit(val_end_epoch))
            test_df = rem_df.filter(F.col("_ts_epoch") > F.lit(val_end_epoch))
        else:
            val_df = rem_df.limit(0)
            test_df = rem_df
    else:
        ordered = [
            row["_ts_epoch"]
            for row in ts_df.select("_ts_epoch").orderBy(F.col("_ts_epoch").asc()).collect()
        ]
        n_total = len(ordered)
        if n_total < 3:
            raise BugfixModelError(
                f"Cần tối thiểu 3 commit để chia temporal split, hiện có {n_total}"
            )
        train_idx = max(0, min(n_total - 2, int(math.floor(n_total * config.train_ratio)) - 1))
        train_cutoff = ordered[train_idx]
        if config.val_ratio > 0:
            val_idx = max(
                train_idx + 1,
                min(n_total - 2, int(math.floor(n_total * (config.train_ratio + config.val_ratio))) - 1),
            )
            val_cutoff = ordered[val_idx]
        else:
            val_cutoff = train_cutoff

        train_df = ts_df.filter(F.col("_ts_epoch") <= F.lit(train_cutoff))
        if val_cutoff > train_cutoff:
            val_df = ts_df.filter(
                (F.col("_ts_epoch") > F.lit(train_cutoff))
                & (F.col("_ts_epoch") <= F.lit(val_cutoff))
            )
            test_df = ts_df.filter(F.col("_ts_epoch") > F.lit(val_cutoff))
        else:
            val_df = ts_df.limit(0)
            test_df = ts_df.filter(F.col("_ts_epoch") > F.lit(train_cutoff))

    bounds = train_df.agg(
        F.min(F.col(time_col).cast("timestamp")).alias("min_ts"),
        F.max(F.col(time_col).cast("timestamp")).alias("max_ts"),
    ).first()
    if bounds is None or bounds["min_ts"] is None or bounds["max_ts"] is None:
        raise BugfixModelError("Train window rỗng sau khi chia theo thời gian")

    train_window = (
        bounds["min_ts"].strftime("%Y-%m-%dT%H:%M:%SZ"),
        bounds["max_ts"].strftime("%Y-%m-%dT%H:%M:%SZ"),
    )
    return train_df.drop("_ts_epoch"), val_df.drop("_ts_epoch"), test_df.drop("_ts_epoch"), train_window


def _attach_inverse_class_weights(df: DataFrame, label_col: str = "train_label") -> DataFrame:
    counts = {
        int(row[label_col]): int(row["count"])
        for row in df.groupBy(label_col).count().collect()
    }
    if 0 not in counts or 1 not in counts:
        raise BugfixModelError(
            f"Tập huấn luyện cần cả nhãn 0 và 1; phân bố hiện tại: {counts}"
        )
    total = counts[0] + counts[1]
    w0 = total / (2.0 * counts[0])
    w1 = total / (2.0 * counts[1])
    return df.withColumn(
        "class_weight",
        F.when(F.col(label_col) == 1, F.lit(w1)).otherwise(F.lit(w0)),
    )


def _featurize_tokens(
    df: DataFrame,
    *,
    stopwords: list[str],
    hash_dimension: int,
) -> DataFrame:
    normalized = df.withColumn("norm_text", normalize_commit_message_col("subject", "body"))
    tokenized = RegexTokenizer(
        inputCol="norm_text",
        outputCol="raw_tokens",
        pattern=r"\s+",
        gaps=True,
        minTokenLength=2,
    ).transform(normalized)
    filtered = StopWordsRemover(
        inputCol="raw_tokens",
        outputCol="filtered_tokens",
        stopWords=stopwords,
        caseSensitive=False,
    ).transform(tokenized)
    tf_df = HashingTF(
        inputCol="filtered_tokens",
        outputCol="tf",
        numFeatures=hash_dimension,
    ).transform(filtered)
    return tf_df


def evaluate_bugfix_predictions(
    df: DataFrame,
    *,
    label_col: str = "train_label",
    pred_col: str = "is_bugfix",
) -> dict[str, float]:
    """Evaluation hook tính precision, recall, F1 (không đặt ngưỡng Stage 3)."""

    labeled = df.filter(F.col(label_col).isNotNull())
    row = labeled.agg(
        F.count("*").alias("total"),
        F.sum(F.when(F.col(label_col) == 1, 1).otherwise(0)).alias("support_pos"),
        F.sum(
            F.when((F.col(label_col) == 1) & (F.col(pred_col) == F.lit(True)), 1).otherwise(0)
        ).alias("tp"),
        F.sum(
            F.when((F.col(label_col) == 0) & (F.col(pred_col) == F.lit(True)), 1).otherwise(0)
        ).alias("fp"),
        F.sum(
            F.when((F.col(label_col) == 1) & (F.col(pred_col) == F.lit(False)), 1).otherwise(0)
        ).alias("fn"),
    ).first()
    if row is None or int(row["total"] or 0) == 0:
        return {"precision": 0.0, "recall": 0.0, "f1": 0.0, "support_pos": 0.0, "support_total": 0.0}

    tp = float(row["tp"] or 0)
    fp = float(row["fp"] or 0)
    fn = float(row["fn"] or 0)
    precision = tp / (tp + fp) if (tp + fp) > 0 else 0.0
    recall = tp / (tp + fn) if (tp + fn) > 0 else 0.0
    f1 = (2 * precision * recall / (precision + recall)) if (precision + recall) > 0 else 0.0
    return {
        "precision": precision,
        "recall": recall,
        "f1": f1,
        "support_pos": float(row["support_pos"] or 0),
        "support_total": float(row["total"] or 0),
    }


class BugfixClassifier:
    """Interface suy luận is_bugfix từ artifact JSON đã lưu (DEC-19)."""

    def __init__(self, saved: SavedArtifact) -> None:
        payload = saved.payload
        if saved.metadata.model_type != MODEL_TYPE:
            raise ArtifactError(
                f"Sai model_type: mong đợi {MODEL_TYPE!r}, nhận {saved.metadata.model_type!r}"
            )
        feature_config = dict(payload.get("feature_config") or {})
        self.model_version = saved.metadata.model_version
        self.threshold = float(
            payload.get("threshold", saved.metadata.threshold if saved.metadata.threshold is not None else 0.5)
        )
        self.hash_dimension = int(feature_config["hash_dimension"])
        self.stopwords = list(feature_config.get("stopwords") or [])
        idf = [float(x) for x in payload["idf"]]
        coefficients = [float(x) for x in payload["coefficients"]]
        if len(idf) != self.hash_dimension or len(coefficients) != self.hash_dimension:
            raise ArtifactError(
                f"Kích thước vector không khớp hash_dimension={self.hash_dimension}"
            )
        self.intercept = float(payload["intercept"])
        self.effective_weights = [c * i for c, i in zip(coefficients, idf)]

    @classmethod
    def load(
        cls,
        store: ModelArtifactStore,
        model_version: str = "latest",
    ) -> "BugfixClassifier":
        saved = store.load(MODEL_TYPE, model_version)
        return cls(saved)

    def _score_tf_vector(self, tf_vec: Vector | None, norm_text: str | None) -> float:
        if not norm_text or tf_vec is None:
            return 0.0
        weights = self.effective_weights
        z = self.intercept
        if hasattr(tf_vec, "indices") and hasattr(tf_vec, "values"):
            for idx, val in zip(tf_vec.indices, tf_vec.values):
                z += weights[int(idx)] * float(val)
        else:
            for idx, val in enumerate(tf_vec.toArray()):
                if val != 0.0:
                    z += weights[idx] * float(val)
        if z >= 0:
            return 1.0 / (1.0 + math.exp(-z))
        exp_z = math.exp(z)
        return exp_z / (1.0 + exp_z)

    def classify_dataframe(
        self,
        df: DataFrame,
        *,
        updated_at: datetime | None = None,
    ) -> DataFrame:
        """Dự đoán is_bugfix và probability cho DataFrame commit."""

        repo_col = _resolve_repo_col(df)
        time_col = _resolve_time_col(df)

        if "subject" not in df.columns or "body" not in df.columns:
            raise BugfixModelError("Input DataFrame thiếu cột subject/body")

        featured = _featurize_tokens(
            df,
            stopwords=self.stopwords,
            hash_dimension=self.hash_dimension,
        )

        empty_count = featured.filter(F.col("norm_text") == "").count()
        if empty_count > 0:
            LOGGER.info("Phát hiện %d commit message rỗng -> gán probability=0.0, is_bugfix=False", empty_count)

        effective_weights = self.effective_weights
        intercept = self.intercept

        def _prob_fn(tf_vec: Any, norm_text: str | None) -> float:
            if not norm_text or tf_vec is None:
                return 0.0
            z = intercept
            for idx, val in zip(tf_vec.indices, tf_vec.values):
                z += effective_weights[int(idx)] * float(val)
            if z >= 0:
                return float(1.0 / (1.0 + math.exp(-z)))
            exp_z = math.exp(z)
            return float(exp_z / (1.0 + exp_z))

        prob_udf = F.udf(_prob_fn, DoubleType())
        scored = featured.withColumn("probability", prob_udf(F.col("tf"), F.col("norm_text")))
        ts = (updated_at or datetime.now(timezone.utc)).astimezone(timezone.utc).replace(tzinfo=None)

        return scored.select(
            F.col(repo_col).alias("repo"),
            F.col("commit_hash"),
            F.col(time_col).cast("timestamp").alias("committed_at"),
            (F.col("probability") >= F.lit(self.threshold)).alias("is_bugfix"),
            F.col("probability"),
            F.lit(self.model_version).alias("model_version"),
            F.lit(ts).cast("timestamp").alias("updated_at"),
        )

    def classify(
        self,
        commit_message: str,
        *,
        spark: SparkSession | None = None,
    ) -> dict[str, Any]:
        """Interface suy luận một commit message đơn lẻ -> {is_bugfix, probability, model_version}."""

        if not commit_message or not commit_message.strip():
            return {
                "is_bugfix": False,
                "probability": 0.0,
                "model_version": self.model_version,
            }

        session = spark or SparkSession.getActiveSession()
        if session is None:
            raise BugfixModelError("Cần SparkSession đang hoạt động hoặc truyền qua tham số spark=")

        sample = session.createDataFrame(
            [
                {
                    "repo": "_single",
                    "commit_hash": "0" * 40,
                    "committed_at": datetime(2026, 1, 1, tzinfo=timezone.utc),
                    "subject": commit_message,
                    "body": "",
                }
            ]
        )
        row = self.classify_dataframe(sample).select("is_bugfix", "probability").first()
        assert row is not None
        return {
            "is_bugfix": bool(row["is_bugfix"]),
            "probability": float(row["probability"]),
            "model_version": self.model_version,
        }


def train_bugfix_classifier(
    spark: SparkSession,
    commits_df: DataFrame,
    store: ModelArtifactStore,
    config: BugfixTrainConfig | None = None,
    *,
    label_col: str | None = None,
) -> BugfixTrainResult:
    """Huấn luyện Bugfix Classifier từ commits DataFrame và lưu vào ModelArtifactStore."""

    cfg = config or BugfixTrainConfig()
    time_col = _resolve_time_col(commits_df)

    if "subject" not in commits_df.columns or "body" not in commits_df.columns:
        raise BugfixModelError("commits_df thiếu cột subject hoặc body")

    working = commits_df.withColumn("norm_text", normalize_commit_message_col("subject", "body"))
    if label_col is not None:
        if label_col not in working.columns:
            raise BugfixModelError(f"Không tìm thấy cột nhãn {label_col!r}")
        working = working.filter(F.col(label_col).isNotNull()).withColumn(
            "train_label", F.col(label_col).cast("int")
        )
    else:
        pattern = _keyword_regex(cfg.weak_label_keywords)
        working = working.withColumn(
            "train_label",
            F.when(F.col("norm_text").rlike(pattern), F.lit(1)).otherwise(F.lit(0)),
        )

    train_df, val_df, test_df, train_window = _temporal_split(working, time_col, cfg)
    train_weighted = _attach_inverse_class_weights(train_df, label_col="train_label")

    stopwords = _build_stopwords(cfg.exclude_keywords_from_features)
    train_tf = _featurize_tokens(
        train_weighted,
        stopwords=stopwords,
        hash_dimension=cfg.hash_dimension,
    )

    idf_model = IDF(
        inputCol="tf",
        outputCol="tfidf",
        minDocFreq=cfg.min_doc_freq,
    ).fit(train_tf)
    train_tfidf = idf_model.transform(train_tf)

    lr = LogisticRegression(
        featuresCol="tfidf",
        labelCol="train_label",
        weightCol="class_weight",
        maxIter=cfg.max_iter,
        regParam=cfg.reg_param,
    )
    lr_model = lr.fit(train_tfidf)

    now = datetime.now(timezone.utc)
    feature_config = {
        "hash_dimension": cfg.hash_dimension,
        "min_doc_freq": cfg.min_doc_freq,
        "weak_label_keywords": list(cfg.weak_label_keywords),
        "exclude_keywords_from_features": list(cfg.exclude_keywords_from_features),
        "stopwords": stopwords,
    }
    artifact_payload = {
        "feature_version": FEATURE_VERSION,
        "threshold": cfg.threshold,
        "train_window": list(train_window),
        "feature_config": feature_config,
        "idf": [float(v) for v in idf_model.idf.toArray().tolist()],
        "coefficients": [float(v) for v in lr_model.coefficients.toArray().tolist()],
        "intercept": float(lr_model.intercept),
    }
    metadata_fields = {
        "trained_at": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "feature_version": FEATURE_VERSION,
        "features": ["subject", "body"],
        "train_window": list(train_window),
        "threshold": cfg.threshold,
        "seed": cfg.seed,
        "feature_config": {
            "hash_dimension": cfg.hash_dimension,
            "min_doc_freq": cfg.min_doc_freq,
            "weak_label_keywords": list(cfg.weak_label_keywords),
            "exclude_keywords_from_features": list(cfg.exclude_keywords_from_features),
        },
        "label_transport": "DEC-24: parquet data/labels/commit_labels",
    }
    saved = store.save(
        MODEL_TYPE,
        artifact_payload,
        metadata_fields,
        model_version=cfg.model_version,
        now=now,
    )

    classifier = BugfixClassifier(saved)
    train_rows = train_df.count()
    val_rows = val_df.count()
    test_rows = test_df.count()

    val_metrics: dict[str, float] = {}
    if val_rows > 0:
        val_pred = classifier.classify_dataframe(val_df).select("commit_hash", "is_bugfix")
        val_eval = val_df.select("commit_hash", "train_label").join(val_pred, on="commit_hash", how="inner")
        val_metrics = evaluate_bugfix_predictions(val_eval, label_col="train_label", pred_col="is_bugfix")

    test_metrics: dict[str, float] = {}
    if test_rows > 0:
        test_pred = classifier.classify_dataframe(test_df).select("commit_hash", "is_bugfix")
        test_eval = test_df.select("commit_hash", "train_label").join(test_pred, on="commit_hash", how="inner")
        test_metrics = evaluate_bugfix_predictions(test_eval, label_col="train_label", pred_col="is_bugfix")

    LOGGER.info(
        "Đã lưu %s (%s): train=%d, val=%d, test=%d, threshold=%.3f",
        MODEL_TYPE,
        saved.metadata.model_version,
        train_rows,
        val_rows,
        test_rows,
        cfg.threshold,
    )
    return BugfixTrainResult(
        model_version=saved.metadata.model_version,
        artifact_dir=saved.directory,
        train_rows=train_rows,
        val_rows=val_rows,
        test_rows=test_rows,
        val_metrics=val_metrics,
        test_metrics=test_metrics,
        train_window=train_window,
    )


def write_commit_labels_parquet(
    labels_df: DataFrame,
    output_root: Path | str = Path("data/labels/commit_labels"),
) -> Path:
    """Ghi dataset nhãn commit ra Parquet partition theo repo (DEC-24)."""

    dest = Path(output_root)
    dest.parent.mkdir(parents=True, exist_ok=True)
    (
        labels_df.select(
            "repo",
            "commit_hash",
            "committed_at",
            "is_bugfix",
            "probability",
            "model_version",
            "updated_at",
        )
        .write.mode("overwrite")
        .partitionBy("repo")
        .parquet(dest.as_posix())
    )
    return dest
