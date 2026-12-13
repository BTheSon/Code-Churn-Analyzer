# STATUS — Task Pack Data Pipeline

- Cập nhật: 2026-12-12
- Nguồn trạng thái: task file §18 (nếu có), `handoffs/<TASK-ID>.md`, GAP Register, git history.
- Không đánh dấu `COMPLETED` nếu còn GAP blocking chưa có quyết định.

## 1. Bảng trạng thái

| Task | Status | Evidence | Blocking GAP | Handoff |
|---|---|---|---|---|
| `ING-01` | `COMPLETED` | Commit `c09f9a7`; `ingestion/extractor.py`; `tests/ingestion/test_extractor_incremental.py`; handoff claims 16 passed | — | task §18 |
| `ING-02` | `COMPLETED` | `ingestion/normalization/` + `deltas.py`; `tests/ingestion/test_normalization.py` → 9 passed | — (DEC-29) | task §18 |
| `KFK-01` | `COMPLETED` | `ingestion/kafka_producer/`; `tests/ingestion/test_kafka_producer*.py` → 19 passed (1 integration Kafka thật) | — (GAP-06 dùng NULL) | task §18 |
| `STR-01` | `COMPLETED` | `processing/streaming/`; `tests/processing/test_streaming*.py` → 13 passed (2 integration Kafka/ClickHouse) | — (DEC-21; GAP-06 ghi NULL) | task §18 |
| `CH-01` | `COMPLETED` | `storage/clickhouse/init.sql`; `storage/clickhouse/sink/`; `tests/storage` → 23 passed trên ClickHouse 24.3 | — (GAP-23 accepted non-blocking, DEC-20) | task §18 |
| `SYNC-01` | `COMPLETED` | `tools/ch_sync/`; `tests/tools/test_ch_sync.py` → 18 passed; dry-run trên `data/metrics` + `data/cleaned` exit 0 | — (GAP-10 đã chốt DEC-22; loader ghi NULL nếu Parquet thiếu cột; GAP-06 non-blocking) | task §18 |
| `MET-01` | `COMPLETED` | `processing/metrics_job/`; `processing/metrics.py` (`attach_delete_ratio`); `tests/processing/test_metrics*.py` → 11 passed (fake CH) | — (DEC-22, DEC-23) | task §18 |
| `ML-01` | `COMPLETED` | `processing/ml/artifact_store.py`, `bugfix_classifier.py`, `bugfix_cli.py`; `tests/processing/test_ml_artifact_store.py`, `test_ml_bugfix.py` → 7 passed | — (DEC-19, DEC-24) | task §18 |
| `ML-02` | `COMPLETED` | `processing/ml/percent_rank.py`, `risk_dataset.py`, `risk_dataset_cli.py`; `tests/processing/test_ml_percent_rank.py`, `test_ml_risk_dataset.py` → 3 passed | — (DEC-24..27) | task §18 |
| `ML-03` | `COMPLETED` | `processing/ml/risk_trainer.py`, `risk_trainer_cli.py`; `tests/processing/test_ml_risk_training.py` → 3 passed | — (DEC-19, DEC-26, DEC-27) | task §18 |
| `ML-04` | `COMPLETED` | `processing/ml/risk_inference.py`, `risk_inference_cli.py`; `tests/processing/test_ml_risk_inference.py` → 3 passed | — (DEC-19, DEC-24, DEC-27, DEC-28) | task §18 |

## 2. Ghi chú theo task

### ING-01 — COMPLETED

- `GAP-20` đã chốt bằng `DEC-15`.
- Incremental raw extraction, state atomic, delta, rewrite detection, `--force-full`.
- Handoff trong task §18.
- Chưa chạy ingestion thật trên repo lớn.

### ING-02 — COMPLETED

- Đã port normalization/LOC/cleaning/feed và bổ sung `ingestion/normalization/deltas.py` ghép bootstrap + delta incremental trước khi tính LOC (`DEC-29`).
- `GAP-19` giữ quy ước hiện hành (`--no-renames` + lọc `0/0`); mở rộng diff whitespace/rename `DEFERRED` sang Stage 3 (`DEC-29`).
- Kiểm chứng: `tests/ingestion/test_normalization.py` → **9 passed** (bao gồm incremental delta LOC chain và thiếu bootstrap error).
- Handoff: task §18 (cập nhật 2026-12-12).

### CH-01 — COMPLETED

- Đã cập nhật `init.sql` theo contract (nullable, partition tháng, `entropy_raw`,
  `_sync_ledger`) và tạo package `storage/clickhouse/sink/` với 3 mode,
  ledger, writer-busy/stale-source, `rebuild_daily_activity`.
- `GAP-23` accepted non-blocking (DEC-20); không còn GAP blocking.
- Unit + integration: `tests/storage` với `CLICKHOUSE_INTEGRATION=1`
  → **23 passed** trên ClickHouse 24.3 (container `clickhouse-server:24.3`).
- Integration đã xác nhận append idempotent/MV không cộng lặp, upsert theo
  `updated_at`, replace đúng scope, failed/stale/busy ledger, crash-rerun an toàn.
- Handoff: task §18.

### KFK-01 — COMPLETED

- Producer đọc `data/cleaned` bằng pyarrow, phát `commit` trước `file_change`,
  key `repo_id`, `event_id` deterministic, `schema_version=1`.
- `GAP-05` chốt (DEC-17); `GAP-06` xử lý bằng `is_bugfix=NULL` (không phát label event).
- Unit: 18 passed; integration Kafka thật: 1 passed; normalization regression: 7 passed.
- `--mode incremental` chưa lọc delta (GAP-25); không tuyên bố exactly-once.
- Handoff: task §18.

### STR-01 — COMPLETED

- Kafka `commits.raw` → parse/validate → dedupe → ClickHouse `file_changes` qua sink
  `append_new`; record lỗi vào `data/streaming_quarantine`.
- `GAP-18` chốt cho STR-01 bằng **DEC-21**: không watermark, không finalize tuần;
  correction/late event do scoped recompute/upsert sau.
- `GAP-06`: ghi `is_bugfix=NULL`; commit event chỉ đếm/log.
- Unit 11 passed; integration 2 passed (Kafka → sink giả + Kafka → ClickHouse thật);
  CLI `--once` trên topic rỗng exit 0.
- Chưa chạy full `tests/processing`; chưa soak test.
- Handoff: task §18.

### SYNC-01 — COMPLETED

- Tool ẩn `tools/ch_sync` đọc Parquet theo partition Hive, map qua registry,
  gọi sink CH-01; hỗ trợ `cleaned`/`metrics`/`risk` + logical table qua
  `--dataset`, manifest JSON, `--dry-run`, `--force`, `--rebuild-daily-activity`.
- Chia batch theo tháng; `file_changes` mặc định `append_new`, `replace_scope`
  chỉ qua manifest (guard an toàn). Bảng tuần/entropy/risk dùng `replace_scope`
  với scope = các cặp `(repo, week_start)` có trong batch.
- `GAP-21`/`GAP-22` đã chốt (DEC-11/DEC-14); `GAP-10` đã chốt (DEC-22)
  nhưng Parquet legacy thiếu cột nên loader ghi NULL; `GAP-06` non-blocking (không gán label).
- Kiểm chứng: 18 unit test (Parquet fixture + fake ClickHouse) passed; kết hợp
  `tests/storage` unit → 34 passed; dry-run dữ liệu thật cho sqlite (metrics +
  cleaned) exit 0.
- Chưa chạy integration ClickHouse thật (Docker daemon không chạy) và chưa
  bootstrap toàn bộ repo.
- Ghi nhận mâu thuẫn tài liệu: contract §4 snippet khai `added_lines/deleted_lines`
  nullable, nhưng schema contract + sink yêu cầu non-null; tool theo schema/sink.
- Handoff: task §18.

### MET-01 — COMPLETED

- Runner batch/scoped `processing/metrics_job/` tái sử dụng `processing.metrics`/
  `entropy`; đọc `file_changes FINAL` từ ClickHouse hoặc Parquet, ghi
  `file_week_metrics`/`repo_week_entropy` qua sink `replace_scope` theo
  `(repo, week_start)`.
- `GAP-10` chốt bằng **DEC-22**: `delete_ratio = sum(deleted)/churn_abs`, NULL khi
  `churn_abs=0`, miền 0–1.
- `GAP-18` chốt bằng **DEC-23** cho MET-01: không watermark, không finalize tuần;
  late event xử lý bằng recompute scoped.
- Kiểm chứng: `pytest tests/processing/test_metrics.py tests/processing/test_metrics_job.py -q`
  → **11 passed**; chưa chạy integration ClickHouse thật.
- Parquet metrics legacy chưa có `delete_ratio`; SYNC-01 ghi NULL cho đến khi tạo lại.
- Handoff: task §18.

### ML-01..ML-04 — COMPLETED

- Đã triển khai đầy đủ package `processing/ml/` (`artifact_store.py`, `bugfix_classifier.py`, `bugfix_cli.py`, `percent_rank.py`, `risk_dataset.py`, `risk_dataset_cli.py`, `risk_trainer.py`, `risk_trainer_cli.py`, `risk_inference.py`, `risk_inference_cli.py`).
- Các GAP `GAP-06`, `GAP-14`, `GAP-15`, `GAP-16`, `GAP-18` (ML-04) đã chốt bởi `DEC-24..DEC-28`.
- Kiểm chứng: 16 unit tests qua 6 file `tests/processing/test_ml_*.py` đều passed.
- Handoff: xem mục `## 18` trong từng file `ML-01..ML-04`.

## 3. Quy tắc cập nhật

1. Khi task đổi trạng thái, cập nhật bảng này và Handoff tương ứng.
2. Chỉ dùng các status: `COMPLETED`, `PARTIALLY_COMPLETED`, `BLOCKED`, `NOT_STARTED`.
3. `AWAITING_USER_DECISION` là lý do block, ghi kèm status.
4. Không đổi `NOT_STARTED` → `COMPLETED` nếu chưa có AC/check/handoff.
5. Không đổi GAP `OPEN` → `CONFIRMED` nếu chưa có DEC-xx.
