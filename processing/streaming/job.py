"""Dựng Kafka source và streaming query cho STR-01."""

from __future__ import annotations

import logging
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from .batch import SinkFactory, apply_batch
from .config import StreamingConfig

LOGGER = logging.getLogger(__name__)


def build_kafka_stream(spark: SparkSession, config: StreamingConfig) -> DataFrame:
    reader = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", config.kafka_bootstrap_servers)
        .option("subscribe", config.topic)
        .option("startingOffsets", config.starting_offsets)
        .option("failOnDataLoss", str(config.fail_on_data_loss).lower())
    )
    if config.max_offsets_per_trigger:
        reader = reader.option(
            "maxOffsetsPerTrigger", str(config.max_offsets_per_trigger)
        )
    return reader.load()


def build_query(
    spark: SparkSession,
    config: StreamingConfig,
    sink_factory: SinkFactory,
    logger: logging.Logger | None = None,
    once: bool = False,
):
    """Trả về StreamingQuery đã start; caller gọi awaitTermination/stop."""

    log = logger or LOGGER
    stream = build_kafka_stream(spark, config)

    def _process(batch_df: DataFrame, batch_id: int) -> None:
        apply_batch(
            batch_df,
            batch_id,
            config=config,
            sink_factory=sink_factory,
            logger=log,
        )

    writer = (
        stream.writeStream.foreachBatch(_process)
        .option("checkpointLocation", Path(config.checkpoint_dir).as_posix())
        .queryName(config.query_name)
    )
    if once:
        writer = writer.trigger(availableNow=True)
    else:
        writer = writer.trigger(processingTime=config.trigger_interval)
    return writer.start()