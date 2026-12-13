"""CLI cho ML-04: suy luận điểm rủi ro và ghi file_week_risk."""

from __future__ import annotations

import argparse
import json
import logging
import sys
from datetime import date
from pathlib import Path
from typing import Sequence

from processing.spark import configure_console_encoding, create_spark_session

from .risk_inference import (
    RiskInferenceConfig,
    RiskInferenceError,
    run_risk_inference_job,
)


def _parse_date(raw: str | None) -> date | None:
    if not raw:
        return None
    return date.fromisoformat(raw)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m processing.ml.risk_inference_cli",
        description="Chấm điểm rủi ro và ghi file_week_risk (ML-04).",
    )
    parser.add_argument("--source", choices=("clickhouse", "parquet"), default="clickhouse")
    parser.add_argument("--metrics-root", default="data/metrics/file_week")
    parser.add_argument("--cleaned-root", default="data/cleaned/file_changes")
    parser.add_argument("--labels-root", default="data/labels/commit_labels")
    parser.add_argument("--models-root", default="data/models")
    parser.add_argument("--model-version", default="latest")
    parser.add_argument("--repo", action="append", default=[])
    parser.add_argument("--start-week", default=None)
    parser.add_argument("--end-week", default=None)
    parser.add_argument("--no-clickhouse", action="store_true")
    parser.add_argument("--output-parquet-root", default=None)
    parser.add_argument("--metadata-path", default=None)
    parser.add_argument("--source-version", default=None)
    parser.add_argument("--force", action="store_true")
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

    try:
        start_w = _parse_date(args.start_week)
        end_w = _parse_date(args.end_week)
    except ValueError as exc:
        print(f"Ngày không hợp lệ: {exc}", file=sys.stderr)
        return 2

    cfg = RiskInferenceConfig(
        input_source=args.source,
        metrics_root=Path(args.metrics_root),
        cleaned_root=Path(args.cleaned_root),
        labels_root=Path(args.labels_root) if args.labels_root else None,
        models_root=Path(args.models_root),
        model_version=args.model_version,
        repos=tuple(args.repo),
        start_week=start_w,
        end_week=end_w,
        write_clickhouse=not args.no_clickhouse,
        output_parquet_root=Path(args.output_parquet_root) if args.output_parquet_root else None,
        metadata_path=Path(args.metadata_path) if args.metadata_path else None,
        source_version=args.source_version,
        force=args.force,
    )

    spark = create_spark_session(
        app_name="ml04-risk-inference",
        driver_memory=args.driver_memory,
        shuffle_partitions=4,
    )
    try:
        res = run_risk_inference_job(spark, cfg)
        print(
            json.dumps(
                {
                    "model_version": res.model_version,
                    "repos": list(res.repos),
                    "weeks_count": res.weeks_count,
                    "scored_rows": res.scored_rows,
                    "skipped_null_feature_rows": res.skipped_null_feature_rows,
                    "batch_id": res.batch_id,
                    "skipped_sink": res.skipped_sink,
                },
                ensure_ascii=False,
                indent=2,
            )
        )
        return 0
    except (RiskInferenceError, ValueError) as exc:
        print(f"Lỗi ML-04: {exc}", file=sys.stderr)
        return 1
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
