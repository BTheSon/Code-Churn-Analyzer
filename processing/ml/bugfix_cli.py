"""CLI cho ML-01: train và suy luận Bugfix Classifier."""

from __future__ import annotations

import argparse
import json
import logging
import sys
from pathlib import Path
from typing import Sequence

from pyspark.sql import functions as F

from processing.spark import configure_console_encoding, create_spark_session

from .artifact_store import ArtifactError, FilesystemModelArtifactStore
from .bugfix_classifier import (
    BugfixClassifier,
    BugfixModelError,
    BugfixTrainConfig,
    train_bugfix_classifier,
    write_commit_labels_parquet,
)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m processing.ml.bugfix_cli",
        description="Huấn luyện và suy luận Bugfix Classifier (ML-01).",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    train_p = sub.add_parser("train", help="Huấn luyện bugfix classifier từ commits Parquet")
    train_p.add_argument("--input-root", default="data/cleaned/commits", help="Thư mục commits Parquet")
    train_p.add_argument("--models-root", default="data/models", help="Thư mục lưu artifact")
    train_p.add_argument("--repo", action="append", default=[], help="Lọc theo repo (lặp lại được)")
    train_p.add_argument("--hash-dimension", type=int, default=1024, help="Số chiều HashingTF")
    train_p.add_argument("--threshold", type=float, default=0.5, help="Ngưỡng phân loại is_bugfix")
    train_p.add_argument("--max-iter", type=int, default=50, help="Số vòng lặp Logistic Regression")
    train_p.add_argument("--reg-param", type=float, default=0.01, help="Hệ số regularization")
    train_p.add_argument("--seed", type=int, default=42, help="Seed cấu hình")
    train_p.add_argument("--driver-memory", default="2g", help="Spark driver memory")

    infer_p = sub.add_parser("infer", help="Suy luận is_bugfix ra data/labels/commit_labels")
    infer_p.add_argument("--input-root", default="data/cleaned/commits", help="Thư mục commits Parquet")
    infer_p.add_argument("--models-root", default="data/models", help="Thư mục chứa artifact")
    infer_p.add_argument("--model-version", default="latest", help="Phiên bản model hoặc 'latest'")
    infer_p.add_argument("--output-root", default="data/labels/commit_labels", help="Thư mục Parquet nhãn đầu ra")
    infer_p.add_argument("--repo", action="append", default=[], help="Lọc theo repo (lặp lại được)")
    infer_p.add_argument("--driver-memory", default="2g", help="Spark driver memory")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    configure_console_encoding()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s - %(message)s")
    parser = build_parser()
    try:
        args = parser.parse_args(argv)
    except SystemExit as exc:
        return int(exc.code) if isinstance(exc.code, int) else 2

    input_root = Path(args.input_root)
    if not input_root.exists():
        print(f"Không tìm thấy dữ liệu đầu vào: {input_root}", file=sys.stderr)
        return 1

    store = FilesystemModelArtifactStore(args.models_root)
    spark = create_spark_session(
        app_name=f"ml01-bugfix-{args.command}",
        driver_memory=args.driver_memory,
        shuffle_partitions=4,
    )
    try:
        commits_df = spark.read.parquet(input_root.as_posix())
        if args.repo:
            repo_col = "repo_id" if "repo_id" in commits_df.columns else "repo"
            commits_df = commits_df.filter(F.col(repo_col).isin(args.repo))

        if args.command == "train":
            cfg = BugfixTrainConfig(
                hash_dimension=args.hash_dimension,
                threshold=args.threshold,
                max_iter=args.max_iter,
                reg_param=args.reg_param,
                seed=args.seed,
            )
            result = train_bugfix_classifier(spark, commits_df, store, cfg)
            print(
                json.dumps(
                    {
                        "model_version": result.model_version,
                        "artifact_dir": str(result.artifact_dir),
                        "train_rows": result.train_rows,
                        "val_rows": result.val_rows,
                        "test_rows": result.test_rows,
                        "val_metrics": result.val_metrics,
                        "test_metrics": result.test_metrics,
                        "train_window": list(result.train_window),
                    },
                    ensure_ascii=False,
                    indent=2,
                )
            )
            return 0

        classifier = BugfixClassifier.load(store, args.model_version)
        labels_df = classifier.classify_dataframe(commits_df)
        dest = write_commit_labels_parquet(labels_df, args.output_root)
        print(
            json.dumps(
                {
                    "model_version": classifier.model_version,
                    "output_root": str(dest),
                    "rows": labels_df.count(),
                },
                ensure_ascii=False,
                indent=2,
            )
        )
        return 0
    except (ArtifactError, BugfixModelError, ValueError) as exc:
        print(f"Lỗi ML-01: {exc}", file=sys.stderr)
        return 1
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
