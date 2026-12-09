"""CLI: python -m processing.streaming."""

from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

import pyspark

from processing.spark import configure_console_encoding, create_spark_session
from storage.clickhouse.sink import ClickHouseSink, HttpClickHouseClient

from .config import StreamingConfig, StreamingConfigError
from .job import build_query

DEFAULT_KAFKA_PACKAGE = f"org.apache.spark:spark-sql-kafka-0-10_2.13:{pyspark.__version__}"


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m processing.streaming",
        description="Spark Structured Streaming: Kafka commits.raw -> ClickHouse file_changes",
    )
    parser.add_argument("--once", action="store_true", help="Chạy availableNow rồi dừng")
    parser.add_argument("--bootstrap-servers", help="Ghi đè KAFKA_BOOTSTRAP_SERVERS")
    parser.add_argument("--topic", help="Ghi đè KAFKA_TOPIC")
    parser.add_argument(
        "--starting-offsets", choices=("earliest", "latest"), help="Ghi đè STREAM_STARTING_OFFSETS"
    )
    parser.add_argument("--checkpoint-dir", help="Ghi đè CHECKPOINT_DIR")
    parser.add_argument("--quarantine-dir", help="Ghi đè STREAM_QUARANTINE_DIR")
    parser.add_argument("--trigger-interval", help="Ghi đè STREAM_TRIGGER_INTERVAL")
    parser.add_argument("--query-name", help="Ghi đè STREAM_QUERY_NAME")
    parser.add_argument("--max-offsets-per-trigger", type=int)
    parser.add_argument("--fail-on-data-loss", action="store_true")
    parser.add_argument("--driver-memory", default="4g")
    parser.add_argument("--shuffle-partitions", type=int, default=8)
    parser.add_argument(
        "--spark-packages",
        default=DEFAULT_KAFKA_PACKAGE,
        help="Tọa độ Maven của Kafka connector (mặc định theo phiên bản pyspark)",
    )
    parser.add_argument(
        "--no-spark-packages",
        action="store_true",
        help="Không tự tải Kafka connector (dùng khi đã cấu hình sẵn)",
    )
    parser.add_argument("--log-level", default="INFO", choices=("DEBUG", "INFO", "WARNING", "ERROR"))
    return parser


def main(argv: list[str] | None = None) -> int:
    configure_console_encoding()
    args = build_parser().parse_args(argv)
    logging.basicConfig(
        level=getattr(logging, args.log_level),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    log = logging.getLogger("processing.streaming")

    spark = None
    query = None
    try:
        config = StreamingConfig.from_env(
            kafka_bootstrap_servers=args.bootstrap_servers,
            topic=args.topic,
            starting_offsets=args.starting_offsets,
            checkpoint_dir=Path(args.checkpoint_dir) if args.checkpoint_dir else None,
            quarantine_root=Path(args.quarantine_dir) if args.quarantine_dir else None,
            trigger_interval=args.trigger_interval,
            query_name=args.query_name,
            max_offsets_per_trigger=args.max_offsets_per_trigger,
            fail_on_data_loss=True if args.fail_on_data_loss else None,
        )

        extra_configs: dict[str, str] = {}
        if not args.no_spark_packages:
            extra_configs["spark.jars.packages"] = args.spark_packages
        spark = create_spark_session(
            app_name="churn-stream-ingest",
            driver_memory=args.driver_memory,
            shuffle_partitions=args.shuffle_partitions,
            extra_configs=extra_configs,
        )

        def sink_factory() -> ClickHouseSink:
            return ClickHouseSink(HttpClickHouseClient.from_env())

        query = build_query(
            spark,
            config,
            sink_factory,
            logger=log,
            once=args.once,
        )
        print(
            f"Streaming query '{config.query_name}' đã start "
            f"(topic={config.topic}, checkpoint={config.checkpoint_dir})"
        )
        query.awaitTermination()
        return 0
    except StreamingConfigError as exc:
        print(f"Lỗi cấu hình: {exc}", file=sys.stderr)
        return 2
    except KeyboardInterrupt:
        print("Đã yêu cầu dừng streaming.", file=sys.stderr)
        if query is not None:
            query.stop()
        return 0
    except Exception as exc:  # lỗi runtime/Spark/Kafka/ClickHouse
        log.exception("Streaming thất bại")
        print(f"Lỗi streaming: {exc}", file=sys.stderr)
        return 1
    finally:
        if spark is not None:
            spark.stop()