"""CLI cho ML-02: xây dựng Risk Dataset."""

from __future__ import annotations

import argparse
import json
import logging
import sys
from datetime import date
from pathlib import Path
from typing import Sequence

from processing.spark import configure_console_encoding, create_spark_session

from .risk_dataset import RiskDatasetConfig, RiskDatasetError, run_risk_dataset_job


def _parse_date(raw: str | None) -> date | None:
    if not raw:
        return None
    return date.fromisoformat(raw)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m processing.ml.risk_dataset_cli",
        description="Xây dựng Risk Dataset và percent-rank (ML-02).",
    )
    parser.add_argument("--source", choices=("parquet", "clickhouse"), default="parquet")
    parser.add_argument("--metrics-root", default="data/metrics/file_week")
    parser.add_argument("--cleaned-root", default="data/cleaned/file_changes")
    parser.add_argument("--labels-root", default="data/labels/commit_labels")
    parser.add_argument("--output-root", default="data/ml_datasets/risk")
    parser.add_argument("--dataset-version", default="risk_ds_v1")
    parser.add_argument("--repo", action="append", default=[])
    parser.add_argument("--tie-policy", choices=("average", "min", "max"), default="average")
    parser.add_argument(
        "--count-mode",
        choices=("distinct_commits", "file_touches"),
        default="distinct_commits",
    )
    parser.add_argument("--train-end-week", default=None)
    parser.add_argument("--val-end-week", default=None)
    parser.add_argument("--test-start-week", default=None)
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

    labels_path = Path(args.labels_root) if args.labels_root else None
    try:
        cfg = RiskDatasetConfig(
            input_source=args.source,
            metrics_root=Path(args.metrics_root),
            cleaned_root=Path(args.cleaned_root),
            labels_root=labels_path,
            output_root=Path(args.output_root),
            repos=tuple(args.repo),
            dataset_version=args.dataset_version,
            tie_policy=args.tie_policy,
            count_mode=args.count_mode,
            train_end_week=_parse_date(args.train_end_week),
            val_end_week=_parse_date(args.val_end_week),
            test_start_week=_parse_date(args.test_start_week),
        )
    except ValueError as exc:
        print(f"Tham số ngày không hợp lệ: {exc}", file=sys.stderr)
        return 2

    spark = create_spark_session(
        app_name="ml02-risk-dataset",
        driver_memory=args.driver_memory,
        shuffle_partitions=4,
    )
    try:
        res = run_risk_dataset_job(spark, cfg)
        print(
            json.dumps(
                {
                    "output_path": str(res.output_path),
                    "dataset_version": res.dataset_version,
                    "rows": res.rows,
                    "complete_rows": res.complete_rows,
                    "incomplete_rows": res.incomplete_rows,
                    "positive_rows": res.positive_rows,
                    "positive_rate": res.positive_rate,
                    "split_counts": res.split_counts,
                },
                ensure_ascii=False,
                indent=2,
            )
        )
        return 0
    except (RiskDatasetError, ValueError) as exc:
        print(f"Lỗi ML-02: {exc}", file=sys.stderr)
        return 1
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
