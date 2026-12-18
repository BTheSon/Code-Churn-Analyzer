"""CLI cho ML-03: huấn luyện Risk Model (Logistic Regression)."""

from __future__ import annotations

import argparse
import json
import logging
import sys
from pathlib import Path
from typing import Sequence

from processing.spark import configure_console_encoding, create_spark_session

from .artifact_store import ArtifactError, FilesystemModelArtifactStore
from .risk_trainer import RiskTrainConfig, RiskTrainingError, train_risk_model


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m processing.ml.risk_trainer_cli",
        description="Huấn luyện Risk Logistic Regression (ML-03).",
    )
    parser.add_argument("--dataset-path", required=True, help="Thư mục Parquet dataset ML-02")
    parser.add_argument("--models-root", default="data/models", help="Thư mục lưu artifact")
    parser.add_argument("--max-iter", type=int, default=100)
    parser.add_argument("--reg-param", type=float, default=0.01)
    parser.add_argument("--elastic-net-param", type=float, default=0.0)
    parser.add_argument(
        "--percent-rank-policy",
        choices=("average", "min", "max"),
        default="average",
    )
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--eval-report-path", default=None)
    parser.add_argument("--driver-memory", default="2g")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    configure_console_encoding()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s - %(message)s")
    parser = build_parser()
    try:
        args = parser.parse_args(argv)
    except SystemExit as exc:
        return int(exc.code) if isinstance(exc.code, int) else 2

    dataset_path = Path(args.dataset_path)
    if not dataset_path.exists():
        print(f"Không tìm thấy dataset ML-02: {dataset_path}", file=sys.stderr)
        return 1

    store = FilesystemModelArtifactStore(args.models_root)
    cfg = RiskTrainConfig(
        max_iter=args.max_iter,
        reg_param=args.reg_param,
        elastic_net_param=args.elastic_net_param,
        percent_rank_policy=args.percent_rank_policy,
        seed=args.seed,
        evaluation_report_path=Path(args.eval_report_path) if args.eval_report_path else None,
    )
    spark = create_spark_session(
        app_name="ml03-risk-training",
        driver_memory=args.driver_memory,
        shuffle_partitions=4,
    )
    try:
        df = spark.read.option("pathGlobFilter", "*.parquet").parquet(dataset_path.as_posix())
        res = train_risk_model(spark, df, store, cfg)
        print(
            json.dumps(
                {
                    "model_version": res.model_version,
                    "artifact_dir": str(res.artifact_dir),
                    "train_rows": res.train_rows,
                    "val_rows": res.val_rows,
                    "test_rows": res.test_rows,
                    "skipped_null_feature_rows": res.skipped_null_feature_rows,
                    "coefficients": res.coefficients,
                    "intercept": res.intercept,
                    "train_window": list(res.train_window),
                    "evaluation": res.evaluation,
                },
                ensure_ascii=False,
                indent=2,
            )
        )
        return 0
    except (ArtifactError, RiskTrainingError, ValueError) as exc:
        print(f"Lỗi ML-03: {exc}", file=sys.stderr)
        return 1
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
