"""Tính entropy chuẩn hóa theo (repo, week_start) bằng DataFrame API thuần.

Công thức:
- Chỉ xét các tệp có churn_abs > 0.
- p_i = churn_abs_i / total_churn.
- H = -sum(p_i * log2(p_i)).
- n = 1  -> entropy_norm = 0.0.
- n > 1  -> entropy_norm = H / log2(n).
- n = 0  -> entropy_norm = NULL (tuần tồn tại nhưng không có churn dương).

Hàm compute_entropy không phụ thuộc foreachBatch, watermark hay state
streaming; có thể chạy trực tiếp trên Parquet hoặc DataFrame nhỏ trong test.
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from processing.metrics import FILE_WEEK_COLUMNS

ENTROPY_COLUMNS = [
    "repo",
    "week_start",
    "n_files",
    "total_churn",
    "entropy_raw",
    "entropy_norm",
    "updated_at",
]

UNIT_TOLERANCE = 1e-9


class EntropyValidationError(ValueError):
    """Entropy vi phạm miền giá trị hoặc chứa NaN/Infinity."""


def _positive_churn(file_week: DataFrame) -> DataFrame:
    return (
        file_week.select("repo", "week_start", "file_path", "churn_abs")
        .filter(F.col("churn_abs").isNotNull())
        .filter(F.col("churn_abs") > 0)
    )


def _entropy_contributions(positive: DataFrame, totals: DataFrame) -> DataFrame:
    """Gắn total_churn rồi tính E_i = -p_i * log2(p_i)."""
    joined = positive.join(
        F.broadcast(totals), on=["repo", "week_start"], how="inner"
    )
    p = F.col("churn_abs").cast("double") / F.col("total_churn").cast(
        "double"
    )
    return joined.withColumn("p", p).withColumn(
        "entropy_contrib", -p * F.log2(p)
    )


def _clamp_unit(column: F.Column) -> F.Column:
    """Chỉ sửa sai số floating cực nhỏ; giá trị lệch thật sẽ bị validate chặn."""
    return (
        F.when(
            column < 0,
            F.when(column >= -UNIT_TOLERANCE, F.lit(0.0)).otherwise(column),
        )
        .when(
            column > 1,
            F.when(
                column <= 1 + UNIT_TOLERANCE, F.lit(1.0)
            ).otherwise(column),
        )
        .otherwise(column)
    )


def compute_entropy(file_week: DataFrame, salt_buckets: int = 0) -> DataFrame:
    """Tính entropy cho từng (repo, week_start).

    salt_buckets > 0 bật kiểu tổng hợp hai pha có salt để giảm skew. Kết quả
    luôn được cộng dồn theo salt trước khi tính entropy; tuyệt đối không tính
    entropy riêng từng salt rồi lấy trung bình.
    """
    if salt_buckets < 0:
        raise ValueError("salt_buckets phải >= 0")

    base = (
        file_week.select("repo", "week_start", "file_path", "churn_abs")
        .filter(F.col("churn_abs").isNotNull())
    )
    # Giữ lại mọi tuần xuất hiện trong file_week, kể cả tuần toàn churn = 0.
    weeks = base.select("repo", "week_start").distinct()
    positive = base.filter(F.col("churn_abs") > 0)

    if salt_buckets > 0:
        positive = positive.withColumn(
            "_salt",
            F.pmod(
                F.xxhash64("repo", "week_start", "file_path"),
                F.lit(salt_buckets),
            ),
        )
        partial = positive.groupBy("repo", "week_start", "_salt").agg(
            F.sum("churn_abs").cast("long").alias("_partial_churn"),
            F.count(F.lit(1)).cast("long").alias("_partial_count"),
        )
        totals = partial.groupBy("repo", "week_start").agg(
            F.sum("_partial_churn").cast("long").alias("total_churn"),
            F.sum("_partial_count").cast("long").alias("n_files"),
        )
        contributions = _entropy_contributions(positive, totals)
        partial_entropy = contributions.groupBy(
            "repo", "week_start", "_salt"
        ).agg(F.sum("entropy_contrib").alias("_partial_entropy"))
        raw = partial_entropy.groupBy("repo", "week_start").agg(
            F.sum("_partial_entropy").alias("entropy_raw")
        )
    else:
        totals = positive.groupBy("repo", "week_start").agg(
            F.sum("churn_abs").cast("long").alias("total_churn"),
            F.count(F.lit(1)).cast("long").alias("n_files"),
        )
        contributions = _entropy_contributions(positive, totals)
        raw = contributions.groupBy("repo", "week_start").agg(
            F.sum("entropy_contrib").alias("entropy_raw")
        )

    result = (
        weeks.join(totals, on=["repo", "week_start"], how="left")
        .join(raw, on=["repo", "week_start"], how="left")
        .withColumn("n_files", F.coalesce(F.col("n_files"), F.lit(0)))
        .withColumn(
            "total_churn", F.coalesce(F.col("total_churn"), F.lit(0))
        )
    )

    n = F.col("n_files")
    raw_entropy = F.col("entropy_raw")
    normalized = (
        F.when(n == 0, F.lit(None).cast("double"))
        .when(n == 1, F.lit(0.0))
        .when(
            (n > 1) & raw_entropy.isNotNull(),
            raw_entropy / F.log2(n.cast("double")),
        )
        .otherwise(F.lit(None).cast("double"))
    )
    result = result.withColumn(
        "entropy_raw",
        F.when(n == 0, F.lit(None).cast("double")).otherwise(raw_entropy),
    ).withColumn("entropy_norm", _clamp_unit(normalized))
    result = result.withColumn("updated_at", F.current_timestamp())
    return result.select(*ENTROPY_COLUMNS)


def attach_entropy_contrib(
    file_week: DataFrame, entropy: DataFrame
) -> DataFrame:
    """Gắn entropy_contrib cho từng tệp dựa trên tổng churn của tuần.

    Tệp có churn_abs <= 0 hoặc tuần có total_churn <= 0 nhận NULL, không nhận
    0, để phân biệt "không đóng góp" với "không xác định".
    """
    totals = entropy.select("repo", "week_start", "total_churn")
    joined = file_week.join(
        F.broadcast(totals), on=["repo", "week_start"], how="left"
    )
    valid = (F.col("churn_abs") > 0) & (F.col("total_churn") > 0)
    p = F.when(
        valid,
        F.col("churn_abs").cast("double")
        / F.col("total_churn").cast("double"),
    )
    joined = joined.withColumn("entropy_contrib", -p * F.log2(p))
    if set(FILE_WEEK_COLUMNS).issubset(joined.columns):
        return joined.select(*FILE_WEEK_COLUMNS)
    # Cho phép đầu vào tối thiểu trong unit test: giữ nguyên cột gốc.
    return joined.select(*file_week.columns, "entropy_contrib")


def validate_entropy(entropy: DataFrame) -> dict[str, int | float]:
    """Kiểm tra miền [0, 1], không NaN/Infinity và trả về bộ đếm."""
    norm = F.col("entropy_norm")
    bad = (
        F.isnan(norm)
        | (norm == F.lit(float("inf")))
        | (norm == F.lit(float("-inf")))
    )
    row = (
        entropy.agg(
            F.count(F.lit(1)).alias("entropy_rows"),
            F.sum(F.when(norm.isNull(), 1).otherwise(0)).alias("null_rows"),
            F.sum(F.when(F.col("n_files") == 0, 1).otherwise(0)).alias(
                "zero_file_weeks"
            ),
            F.sum(F.when(F.col("n_files") == 1, 1).otherwise(0)).alias(
                "single_file_weeks"
            ),
            F.sum(F.when(bad, 1).otherwise(0)).alias("bad_values"),
            F.min(norm).alias("min_entropy"),
            F.max(norm).alias("max_entropy"),
        )
        .first()
        .asDict()
    )
    stats: dict[str, int | float] = {
        "entropy_rows": int(row["entropy_rows"] or 0),
        "null_rows": int(row["null_rows"] or 0),
        "zero_file_weeks": int(row["zero_file_weeks"] or 0),
        "single_file_weeks": int(row["single_file_weeks"] or 0),
        "bad_values": int(row["bad_values"] or 0),
    }
    if row["min_entropy"] is not None:
        stats["min_entropy"] = float(row["min_entropy"])
    if row["max_entropy"] is not None:
        stats["max_entropy"] = float(row["max_entropy"])

    if stats["bad_values"]:
        raise EntropyValidationError(
            f"Có {stats['bad_values']} giá trị entropy là NaN/Infinity."
        )
    if stats.get("min_entropy", 0.0) < -UNIT_TOLERANCE:
        raise EntropyValidationError(
            f"entropy_norm nhỏ hơn 0: {stats['min_entropy']}"
        )
    if stats.get("max_entropy", 0.0) > 1 + UNIT_TOLERANCE:
        raise EntropyValidationError(
            f"entropy_norm lớn hơn 1: {stats['max_entropy']}"
        )
    return stats
