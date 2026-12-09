# STR-01 — Spark Structured Streaming Ingestion

## 1. Objective

Xây dựng Spark Structured Streaming đọc topic `commits.raw`, parse hai event type, validate, dedupe, và ghi `file_changes` vào ClickHouse qua sink idempotent.

## 2. Background

Hiện tại `processing/` chỉ có batch. Không có Kafka source, watermark, checkpoint streaming, hay ClickHouse direct writer. Thiết kế §2.3.2 yêu cầu Spark đọc Kafka, `dropDuplicates` theo `(repo, commit_hash, file_path)`, và §2.3.3 yêu cầu sink idempotent.

Task này là consumer đầu tiên; các metric/ML job đọc `file_changes` hoặc event tiếp theo.

## 3. Source of Truth

- `docs/Phan_tich_thiet_ke_he_thong.md` §2.3.1, §2.3.2, §2.3.3, §2.4.1, §2.5.1.
- `docs/ghi_chu_ky_thuat.md` §2 (watermark), §5.1, §5.2, §5.6.
- `contracts/kafka-event-contract.md`.
- `contracts/clickhouse-schema-contract.md`.
- `contracts/clickhouse-sink-contract.md`.
- `processing/README.md` (batch transforms, Spark factory).

## 4. Current State

**Existing files**

- `processing/spark.py` (`create_spark_session`).
- `processing/metrics.py`, `entropy.py` (batch transforms).
- `processing/README.md` xác nhận không có streaming.
- `storage/clickhouse/init.sql` (DDL).
- `storage/clickhouse/sink/` sẽ do CH-01 tạo.

**Existing behavior**

- Chưa có Kafka consumer.
- Chưa có checkpoint streaming.
- Chưa có direct CH writer.

**Unknowns**

- Watermark/late event policy (GAP-18).
- Label `is_bugfix` transport (GAP-06).
- Topic partitions/parallelism.

## 5. Scope

- Spark Structured Streaming job:
  - đọc `commits.raw`;
  - parse envelope + payload;
  - lọc `event_type`;
  - validate schema;
  - dedupe;
  - ghi `file_changes` qua `ClickHouseSink`.
- `commit` event:
  - dùng cho label/classifier (nếu có contract) hoặc lưu tạm/quarantine.
- `file_change` event:
  - ghi `file_changes`.
- Checkpoint:
  - `checkpointLocation` cấu hình được;
  - `foreachBatch` với `batch_id`.
- Error handling:
  - record lỗi → quarantine/log, không làm chết query.
- CLI/config:
  - `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_TOPIC`, `CHECKPOINT_DIR`, `CLICKHOUSE_*`.
- Testable:
  - parse/validate/dedupe unit test;
  - integration với Kafka/CH nếu môi trường cho phép.

## 6. Out of Scope

- Tính metrics/entropy.
- ML training/inference.
- Kafka producer.
- API.
- Sửa DDL/sink library (thuộc CH-01).

## 7. Input Contract

- Kafka event theo `kafka-event-contract.md`.
- Topic `commits.raw`, key `repo_id`.
- `schema_version` hiện `1`.
- Cấu hình Kafka/CH/checkpoint.

## 8. Output Contract

- `file_changes` theo `clickhouse-schema-contract.md`.
- `is_bugfix` có thể NULL nếu label chưa có.
- Không ghi metrics/risk.
- Checkpoint streaming.
- Log/quarantine cho record lỗi.

## 9. Functional Requirements

1. Đọc Kafka từ `commits.raw`.
2. Parse JSON envelope.
3. Validate `event_type`, `schema_version`, `repo_id`, payload.
4. Với `file_change`:
   - dedupe theo `(repo, commit_hash, file_path)`;
   - ghi `file_changes` qua sink.
5. Với `commit`:
   - không ghi `file_changes`;
   - cung cấp cho label/classifier theo contract (nếu có);
   - nếu chưa có, log/quarantine hoặc bỏ qua có kiểm soát.
6. `dropDuplicates` trước khi ghi; sink cũng idempotent.
7. Checkpoint để restart không mất/không nhân đôi.
8. Trigger/batch interval cấu hình.
9. Record lỗi không làm chết query.
10. Không ghi record thiếu khóa/bắt buộc.

## 10. Technical Constraints

- Dùng `processing.spark.create_spark_session` hoặc factory tương đương.
- UTC.
- Không dùng `collect()` toàn bộ.
- Không ghi CH trực tiếp bằng JDBC ad-hoc; dùng `storage.clickhouse.sink`.
- `foreachBatch` phải truyền `batch_id` ổn định.
- RocksDB state store nếu state lớn (cấu hình `extra_configs`).
- Không tuyên bố exactly-once; dùng sink idempotent.
- Không tự chọn watermark nếu GAP-18 chưa chốt.

## 11. Integration Requirements

- KFK-01 event contract.
- CH-01 sink library + DDL.
- MET-01 đọc `file_changes`.
- ML-01/ML-02 label contract (GAP-06).
- Nếu sink chưa xong, dùng fake sink/Parquet để test parse/dedupe.

## 12. Error Handling and Recovery

| Tình huống | Hành vi |
|---|---|
| JSON lỗi | Log/quarantine, bỏ record |
| Schema version lạ | Fail/quarantine |
| Thiếu khóa | Bỏ record + log |
| Kafka lag | Checkpoint tiếp tục |
| Spark crash | Restart từ checkpoint |
| CH lỗi | Batch fail; sink idempotent retry |
| Record trùng | Dedupe + sink |
| Late event | Theo policy GAP-18; chưa chốt thì không finalize |

## 13. GAPs and Open Decisions

- **GAP-18 (BLOCKING):** watermark/late event/weekly finalization.
- **GAP-06 (BLOCKING):** label `is_bugfix` transport; STR-01 ghi NULL nếu chưa có.
- **GAP-05:** envelope nếu khác contract.
- **GAP-07/08:** đã xử lý bởi CH-01; dùng sink.

## 14. Acceptance Criteria

- [ ] Đọc được `commits.raw`.
- [ ] Parse đúng hai event type.
- [ ] Validate schema/key.
- [ ] Dedupe `(repo_id, commit_hash, file_path)`.
- [ ] Ghi `file_changes` qua sink.
- [ ] Restart từ checkpoint không nhân đôi.
- [ ] Record lỗi không làm chết query.
- [ ] `is_bugfix` NULL nếu chưa có label.
- [ ] Test parse/dedupe + integration nếu có môi trường.
- [ ] Không tính metric.

## 15. Definition of Done

- Code + config + test.
- Handoff ghi:
  - checkpoint path,
  - trigger,
  - sink API,
  - schema version,
  - GAP-18/06 status,
  - lệnh chạy.
- Không sửa DDL/sink (CH-01).

## 16. Handoff Requirements

- File thay đổi.
- Cấu hình/env.
- Cách chạy streaming.
- Checkpoint/restart.
- Test đã chạy.
- Contract dùng.

## 17. Context for a Fresh Coding Session

Bạn đang viết Spark Structured Streaming consumer đầu tiên. Đọc `contracts/kafka-event-contract.md`, `contracts/clickhouse-sink-contract.md`, `contracts/clickhouse-schema-contract.md`, `processing/spark.py`. Mục tiêu là parse/validate/dedupe và ghi `file_changes` qua sink. Không tính metrics/ML. Watermark/label chưa chốt: không tự chọn; ghi `is_bugfix=NULL` nếu chưa có.

---

## 18. Handoff — STR-01 (2026-12-09)

**Outcome:** `COMPLETED` — streaming job đọc `commits.raw`, validate/dedupe và ghi
`file_changes` qua sink; unit test + integration Kafka/ClickHouse đều pass.

### GAP preflight (DEC-16)

| GAP | Trạng thái | Ảnh hưởng AC | Blocking? | Cần quyết định | Phần độc lập |
|---|---|---|---|---|---|
| GAP-18 | RESOLVED cho STR-01 (DEC-21) | watermark/finalize | Không | MET-01 finalize vẫn mở | Ingest + dedupe, không watermark |
| GAP-06 | OPEN | label `is_bugfix` | Không | Transport label thuộc ML-02 | Ghi `is_bugfix=NULL`; commit event chỉ đếm/log |
| GAP-05 | RESOLVED (DEC-17) | envelope | Không | — | Parse theo contract |
| GAP-10..13/17 | Không áp dụng | metrics/model | Không | — | STR-01 không tính metric/score |

Kết luận: không còn GAP blocking cho STR-01.

### File thay đổi

- `processing/streaming/` (mới):
  - `schema.py` — StructType envelope/payload, danh sách cột `file_changes`.
  - `parse.py` — parse/validate, tách `file_changes`, `commits`, `invalid` + `reason`.
  - `quarantine.py` — ghi record lỗi theo `batch_id`, overwrite khi retry.
  - `batch.py` — `apply_batch`: quarantine → sink `append_new` → ledger commit.
  - `job.py` — Kafka source + `foreachBatch`, checkpoint, trigger.
  - `config.py` — `StreamingConfig` từ env/CLI.
  - `cli.py`, `__main__.py`, `__init__.py`.
- `processing/README.md` — mục 8 (STR-01), cập nhật cấu trúc/luồng/kiểm thử/phạm vi.
- `tests/processing/test_streaming.py` — 11 unit test.
- `tests/processing/test_streaming_integration.py` — 2 integration test (gate `STREAM_INTEGRATION=1`).
- Task Pack: DEC-21, GAP Register, `STATUS.md`.

### CLI và cấu hình

```powershell
# Một lần (availableNow)
.\processing\.venv\Scripts\python.exe -m processing.streaming --once

# Liên tục
.\processing\.venv\Scripts\python.exe -m processing.streaming --trigger-interval "10 seconds"
```

- Env: `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_TOPIC`, `STREAM_STARTING_OFFSETS`,
  `CHECKPOINT_DIR` (mặc định `data/checkpoints/streaming/file_changes`),
  `STREAM_QUARANTINE_DIR` (mặc định `data/streaming_quarantine`),
  `STREAM_TRIGGER_INTERVAL`, `STREAM_QUERY_NAME`, `STREAM_MAX_OFFSETS_PER_TRIGGER`,
  `STREAM_FAIL_ON_DATA_LOSS`, `CLICKHOUSE_*`.
- CLI: `--once`, `--bootstrap-servers`, `--topic`, `--starting-offsets`,
  `--checkpoint-dir`, `--quarantine-dir`, `--trigger-interval`, `--query-name`,
  `--max-offsets-per-trigger`, `--fail-on-data-loss`, `--driver-memory`,
  `--shuffle-partitions`, `--spark-packages`, `--no-spark-packages`, `--log-level`.
- Exit: `0` dừng bình thường, `1` lỗi runtime, `2` config/CLI.

### Hành vi

- Kafka connector mặc định `org.apache.spark:spark-sql-kafka-0-10_2.13:<pyspark.version>`
  được tải qua Maven (`spark.jars.packages`); đã kiểm chứng với `4.2.0`.
- Envelope: `event_type` ∈ {`commit`,`file_change`}, `schema_version=1`, `repo_id` bắt buộc.
- Quarantine JSON (`data/streaming_quarantine/batch_id=<id>/`) với `reason`:
  `json_invalid`, `schema_version_unsupported`, `event_type_unknown`, `missing_repo_id`,
  `missing_commit_hash`, `missing_file_path`, `invalid_committed_at`,
  `binary_or_missing_lines`, `negative_lines`.
- `file_change` hợp lệ dedupe theo `(repo, commit_hash, file_path)` trong micro-batch.
- `commit` event: chỉ đếm/log; không lưu (GAP-06).
- Sink: `ClickHouseSink.begin_batch(batch_id="spark:<query_name>:<batchId>",
  source="spark_stream", scope={"months": [...]}, mode="append_new")`; commit sau khi ghi.
- Không watermark, không finalize tuần (DEC-21); correction cùng khóa do scoped recompute/upsert sau.
- `committed_at` giữ chuỗi ISO-8601 UTC đến sink để tránh lệch timezone của
  `to_timestamp` trên Windows; ClickHouse lưu UTC đúng (đã kiểm chứng).
- Sink lỗi → batch fail, checkpoint không tiến; retry an toàn nhờ ledger/idempotent sink.

### Kiểm chứng đã chạy

- `pytest tests/processing/test_streaming.py -q` → **11 passed** (Spark local).
- `pytest tests/processing/test_streaming_integration.py -q` với `STREAM_INTEGRATION=1`
  → **2 passed**:
  - Kafka → Spark → sink giả: 2 file-change, 1 commit, quarantine record lỗi, scope tháng;
  - Kafka → Spark → **ClickHouse thật** (DB tạm): `file_changes` = 2 dòng,
    `committed_at = 2026-01-05 10:00:00` (UTC đúng), `daily_activity` commit = 1.
- CLI smoke `python -m processing.streaming --once` trên topic rỗng → exit `0`,
  query `file_changes_ingest` start/stop bình thường.
- Topic/database tạm bị xóa sau test; không ghi vào `commits.raw`.

### Chưa chạy

- Toàn bộ `tests/processing` trong một lần (mới chạy streaming + integration).
- Soak test/throughput với topic lớn.
- CLI ghi vào `default` DB đang có DDL cũ (xem cảnh báo CH-01); cần recreate DB trước khi chạy thật.

### Deviations / lưu ý

- Code đặt trong `processing/streaming/` (thay vì thư mục mới) vì dùng `processing.spark`
  và trực tiếp gọi sink; module boundary `processing` được mở rộng có ghi trong README.
- Bảng ClickHouse `file_changes` không có `loc_confident`; trường này bị bỏ khi ghi
  (theo `clickhouse-schema-contract`).
- Sink nhận DataFrame qua `toLocalIterator` và materialize trên driver; micro-batch lớn
  sẽ tốn RAM driver. Chưa tối ưu bulk insert ở Stage 3.
- Spark trên Windows có cảnh báo xóa `data/_spark_tmp/...` khi shutdown (file lock);
  không ảnh hưởng exit code/kết quả.

### Handoff cho task sau

- `MET-01`: đọc `file_changes` từ ClickHouse; tuần bị ảnh hưởng có thể recompute scoped.
  Late event/correction: dùng `upsert_partition`/recompute, không dựa vào STR-01.
- `ML-02`: cần label `is_bugfix`; hiện STR-01 ghi `NULL` và bỏ commit event (GAP-06).
- `SYNC-01`: có thể chạy song song; sink serialize theo scope (DEC-14).