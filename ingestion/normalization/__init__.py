"""Chuẩn hóa, làm sạch và tính LOC trước Kafka (ING-02).

Package này độc lập với ``processing`` (legacy batch). Toàn bộ logic LOC/cleaning
được port từ ``processing/loc.py``, ``processing/cleaning.py``,
``processing/path_rules.py`` và ``config/cleaning_rules.yaml`` theo DEC-04.

Các module nặng (PySpark) chỉ được import khi dùng; ``import ingestion.normalization``
không cần pyspark.
"""

__all__ = ["PACKAGE_VERSION"]

PACKAGE_VERSION = "1.0"
