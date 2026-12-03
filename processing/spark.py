"""Khởi tạo SparkSession dùng chung cho các bước xử lý.

Mọi thư mục tạm của Spark/Hadoop được đặt trong project để không ghi ra ngoài
phạm vi dữ liệu của đồ án. Cấu hình mặc định hướng tới máy cá nhân 16 GB RAM.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

# Phải thiết lập trước khi import pyspark để worker/driver dùng đúng Python.
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"

from pyspark.sql import SparkSession


PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_SPARK_TMP = PROJECT_ROOT / "data" / "_spark_tmp"
DEFAULT_SPARK_WAREHOUSE = PROJECT_ROOT / "data" / "_spark_warehouse"


def configure_console_encoding() -> None:
    """Ép stdout/stderr sang UTF-8 để log tiếng Việt không lỗi trên Windows."""
    for stream in (sys.stdout, sys.stderr):
        reconfigure = getattr(stream, "reconfigure", None)
        if reconfigure is not None:
            try:
                reconfigure(encoding="utf-8", errors="replace")
            except (OSError, ValueError):
                pass


def create_spark_session(
    app_name: str = "churn-data-processing",
    driver_memory: str = "4g",
    shuffle_partitions: int = 8,
    master: str = "local[*]",
    local_dir: Path | str | None = None,
    warehouse_dir: Path | str | None = None,
    extra_configs: dict[str, str] | None = None,
) -> SparkSession:
    """Tạo SparkSession với thư mục tạm nằm trong project.

    extra_configs được áp dụng sau cấu hình mặc định, dùng cho benchmark
    (bật/tắt AQE, Spark UI, event log) mà không đổi hành vi pipeline thường.
    """
    local_path = Path(local_dir) if local_dir is not None else DEFAULT_SPARK_TMP
    warehouse_path = (
        Path(warehouse_dir)
        if warehouse_dir is not None
        else DEFAULT_SPARK_WAREHOUSE
    )
    local_path.mkdir(parents=True, exist_ok=True)
    warehouse_path.mkdir(parents=True, exist_ok=True)

    local_posix = local_path.as_posix()
    warehouse_posix = warehouse_path.as_posix()

    builder = (
        SparkSession.builder.appName(app_name)
        .master(master)
        .config("spark.driver.memory", driver_memory)
        .config("spark.local.dir", local_posix)
        .config("spark.sql.warehouse.dir", warehouse_posix)
        .config("spark.driver.extraJavaOptions", f"-Djava.io.tmpdir={local_posix}")
        .config("spark.executor.extraJavaOptions", f"-Djava.io.tmpdir={local_posix}")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.parquet.compression.codec", "zstd")
        .config("spark.sql.parquet.enableVectorizedReader", "true")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config(
            "spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version",
            "2",
        )
    )
    for key, value in (extra_configs or {}).items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
