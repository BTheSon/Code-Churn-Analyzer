# KFK-01 — Kafka Event Schema and Producer

## 1. Objective

Xây dựng producer gửi dữ liệu đã chuẩn hóa vào Kafka topic `commits.raw`, theo hai event type:

- `commit`: metadata + message.
- `file_change`: bản ghi cấp tệp.

Producer phải giữ thứ tự commit trước file-change, chống trùng khi retry, và không tính metric.

## 2. Background

Hiện tại:

- `ingestion/` chỉ tạo raw/Parquet; không có Kafka client/producer.
- `deploy/docker-compose.yml` có Kafka KRaft.
- `deploy/README.md` đã đặt tên topic `commits.raw` (1 partition dev).
- `contracts/normalized-file-change-contract.md` định nghĩa dữ liệu đầu vào.
- `contracts/kafka-event-contract.md` định nghĩa envelope/event.

## 3. Source of Truth

**Design document**

- `docs/Phan_tich_thiet_ke_he_thong.md`
  - §2.2.1 FR-05.
  - §2.3.1 Bảng 2.9.
  - §2.4.1 Bảng 2.11.
  - §2.5.1.
- `docs/ghi_chu_ky_thuat.md` §2.1 (Kafka interaction), §5.6.

**Module docs**

- `ingestion/README.md` §6, §7.
- `deploy/README.md` §4 (topic).

**Shared contracts**

- `contracts/kafka-event-contract.md`.
- `contracts/normalized-file-change-contract.md`.
- `contracts/normalized-commit-contract.md`.
- `03-decision-log.md` DEC-05, DEC-06, DEC-07.

## 4. Current State

**Existing files**

- `config/repos.yaml`
- `ingestion/extractor.py`
- `ingestion/scripts/parser/*`
- `deploy/docker-compose.yml`
- `deploy/README.md`

**Existing symbols**

- Không có producer class/function.
- `deploy/README.md` có lệnh tạo topic `commits.raw`.

**Existing behavior**

- Chưa gửi Kafka.
- Dữ liệu dừng ở Parquet.
- Topic `commits.raw` đã được tài liệu hóa nhưng chưa có schema.

**Unknowns**

- Thư viện Kafka client.
- Envelope cuối cùng (GAP-05).
- Label `is_bugfix` transport (GAP-06).
- Có cần `event_id`/`ingest_run_id` không.

## 5. Scope

- Chọn/khai báo Kafka client.
- Cấu hình producer:
  - bootstrap servers, topic, key, acks, retries, idempotence.
- Serialize JSON UTF-8 theo contract.
- Phát `commit` trước `file_change` cho mỗi commit.
- CLI:
  - `python -m ingestion.kafka_producer --repo ... --mode bootstrap|incremental`.
- Retry/backoff, lỗi rõ ràng.
- Log event_id/partition/offset.
- Test với Kafka test container hoặc mock producer.
- Cập nhật requirements/README.

## 6. Out of Scope

- Spark consumer.
- ClickHouse.
- Tính metric.
- Label classifier.
- Tạo topic tự động trong production (có thể cung cấp lệnh).

## 7. Input Contract

- Normalized feed từ ING-02 theo `normalized-file-change-contract.md`.
- Commit metadata từ `normalized-commit-contract.md` (`subject`/`body`).
- Cấu hình:
  - `KAFKA_BOOTSTRAP_SERVERS`
  - `KAFKA_TOPIC` (mặc định `commits.raw`)
  - `KAFKA_SECURITY_PROTOCOL` (nếu cần)
  - `KAFKA_ACKS`, `KAFKA_RETRIES`, `KAFKA_IDEMPOTENCE`
- Không nhận dữ liệu chưa chuẩn hóa.

## 8. Output Contract

- Kafka messages theo `kafka-event-contract.md`.
- `event_type=commit`:
  - payload commit_hash, parent_hashes, committed_at, author, subject, body.
- `event_type=file_change`:
  - payload commit_hash, file_path, committed_at, author, added/deleted, loc_after, loc_confident, is_bugfix, churn_type.
- `event_id` deterministic.
- `schema_version=1`.
- Không ghi file/CH.

## 9. Functional Requirements

1. Đọc normalized feed theo repo.
2. Với mỗi commit:
   - Gửi `commit` event trước.
   - Gửi các `file_change` event sau.
3. Key = `repo_id`.
4. `acks=all`; idempotence nếu client hỗ trợ.
5. Retry có giới hạn/backoff; không nuốt lỗi.
6. Không gửi record bị lọc.
7. Không gửi trùng khi retry (event_id + idempotent producer/consumer dedupe).
8. Log tiến độ, partition/offset.
9. Exit code: 0 thành công; 1 lỗi gửi; 2 config/CLI.
10. Hỗ trợ `--dry-run` (serialize, không gửi).

## 10. Technical Constraints

- JSON UTF-8, không NaN/Infinity.
- Timestamp ISO-8601 UTC.
- `repo_id` đúng `owner_name`.
- `committed_at` = author date.
- Không đổi schema nếu chưa tăng `schema_version`.
- Không dùng `auto.create.topics.enable` làm cơ chế chính; cung cấp lệnh tạo topic.
- Không block vô hạn khi Kafka chết; có timeout.
- Không log secret.

## 11. Integration Requirements

- ING-02 cung cấp normalized feed; producer không đọc Parquet raw trực tiếp nếu có thể.
- STR-01 là consumer; contract là `kafka-event-contract.md`.
- Nếu ING-02 chưa xong, dùng fixture normalized feed để phát triển.
- Nếu label transport chưa chốt, `is_bugfix` có thể NULL.

## 12. Error Handling and Recovery

| Tình huống | Hành vi |
|---|---|
| Kafka không sẵn sàng | Retry/backoff; fail batch sau ngưỡng |
| Serialize lỗi | Fail record, log, không gửi partial |
| Gửi lỗi giữa commit | Retry; event_id giúp dedupe |
| Ack mất | Retry; consumer dedupe |
| Topic không tồn tại | Báo lỗi + lệnh tạo |
| Schema vi phạm | Fail, không gửi |
| `--dry-run` | Không gửi, in thống kê |

## 13. GAPs and Open Decisions

> Cập nhật 2026-12-09: **GAP-05 đã chốt bởi DEC-17** (envelope trong `kafka-event-contract.md`).

- **GAP-05 (RESOLVED — DEC-17):** envelope cuối cùng.
  - Đề xuất: `event_type`, `event_id`, `schema_version`, `produced_at`, `repo_id`, `payload`.
  - Nếu chưa chốt, implement theo contract và đánh dấu `PROPOSED`.
- **GAP-06 (BLOCKING):** label transport.
  - Không thêm label event khi chưa chốt.
- **GAP-18:** late event/watermark thuộc STR-01.
- **GAP-19/20:** normalized feed phụ thuộc ING-02/ING-01.

## 14. Acceptance Criteria

- [ ] Producer gửi đúng `commits.raw`.
- [ ] Commit event trước file-change event.
- [ ] Key `repo_id`.
- [ ] `schema_version=1`, `event_id` deterministic.
- [ ] Retry không tạo bản ghi logic trùng (consumer dedupe được).
- [ ] `--dry-run` hoạt động.
- [ ] Lỗi Kafka rõ ràng, exit code đúng.
- [ ] Test với mock/Kafka container.
- [ ] Không tính metric/label.

## 15. Definition of Done

- Code + test trong `ingestion/`.
- Requirements cập nhật.
- README hướng dẫn chạy.
- Handoff ghi:
  - client/thư viện,
  - config key,
  - event schema,
  - cách chạy,
  - test đã chạy,
  - GAP-05/06.

## 16. Handoff Requirements

- File thay đổi.
- CLI + config.
- JSON examples.
- Cách tạo topic.
- Test/mock.
- Contract status.

## 17. Context for a Fresh Coding Session

Bạn đang viết Kafka producer cho normalized feed. Đọc `contracts/kafka-event-contract.md`, `contracts/normalized-file-change-contract.md`, `deploy/README.md` §4, và `ingestion/README.md`. Topic là `commits.raw`, key `repo_id`, hai event type. Không viết Spark/CH, không tính metric. Nếu envelope chưa chốt, theo contract và ghi `PROPOSED`; label `is_bugfix` có thể NULL.

---

## 18. Handoff — KFK-01 (2026-12-09)

**Outcome:** `COMPLETED` — producer đọc normalized feed, phát đúng hai loại event,
unit test và integration test với Kafka thật đều pass.

### GAP preflight (DEC-16)

| GAP | Trạng thái | Ảnh hưởng AC | Blocking? | Cần quyết định | Phần độc lập |
|---|---|---|---|---|---|
| GAP-05 | RESOLVED (DEC-17) | envelope/key/event_id | Không | — | Toàn bộ producer |
| GAP-06 | OPEN | label `is_bugfix` | **Không** cho KFK-01 | Transport label thuộc ML-02/STR-01 | Gửi `is_bugfix=NULL`, không phát label event |
| GAP-18 | OPEN | watermark/late event | Không | Thuộc STR-01 | Producer chỉ phát event |
| GAP-19/20 | OPEN/RESOLVED | nội dung normalized feed | Không | Thuộc ING-02/ING-01 | Producer không sửa feed |
| GAP-25 | OPEN | `--mode incremental` | Không | Cách tiêu thụ delta thuộc ING-02 | Cả hai mode đọc cùng normalized feed |

Kết luận: không còn GAP blocking cho KFK-01. GAP-06 được xử lý bằng `NULL` đúng contract.

### File thay đổi

- `ingestion/normalization/columns.py` (mới) — hằng số cột contract + hàm map
  `repo`/`author_date` → `repo_id`/`committed_at`, dùng chung cho feed Spark và producer.
- `ingestion/normalization/feed.py` — import hằng số từ `columns.py` (giữ API cũ).
- `ingestion/kafka_producer/` (mới):
  - `errors.py` — `ConfigError`, `FeedError`, `SendError`.
  - `config.py` — `ProducerConfig` từ env/CLI, validate idempotence.
  - `events.py` — envelope/payload, `event_id`, ISO-8601 UTC.
  - `feed.py` — đọc `data/cleaned` bằng pyarrow theo partition tuần.
  - `transport.py` — `EventTransport` + `ConfluentEventTransport`.
  - `runner.py` — `run()` phát commit trước file-change, trả `RunSummary`.
  - `cli.py`, `__main__.py`, `__init__.py`.
- `ingestion/requirements.txt` — thêm `pyarrow>=15`, `confluent-kafka>=2.6`.
- `ingestion/README.md` — §2, §3, §9 (KFK-01), §11 (test), §12 (phạm vi).
- `tests/ingestion/test_kafka_producer.py` — 18 unit test.
- `tests/ingestion/test_kafka_producer_integration.py` — 1 integration test (Kafka thật).
- Task Pack: `STATUS.md`, bảng GAP/README nếu cần.

### CLI

```powershell
# Dry-run
.\ingestion\.venv\Scripts\python.exe -m ingestion.kafka_producer --dry-run --repo sqlite_sqlite

# Gửi thật
.\ingestion\.venv\Scripts\python.exe -m ingestion.kafka_producer --repo sqlite_sqlite
```

- `--repo` (lặp lại), `--mode bootstrap|incremental`, `--dry-run`,
  `--output-root` (mặc định `data/cleaned`), `--bootstrap-servers`, `--topic`,
  `--acks`, `--retries`, `--security-protocol`, `--no-idempotence`,
  `--progress-every`, `--log-level`.
- Exit: `0` thành công/không có repo, `1` lỗi feed/gửi, `2` config/CLI/thiếu thư viện.
- Env: `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_TOPIC` (`commits.raw`), `KAFKA_ACKS` (`all`),
  `KAFKA_RETRIES`, `KAFKA_IDEMPOTENCE` (`true`), `KAFKA_SECURITY_PROTOCOL`,
  `KAFKA_LINGER_MS`, `KAFKA_BATCH_SIZE`, `KAFKA_DELIVERY_TIMEOUT_MS`,
  `KAFKA_REQUEST_TIMEOUT_MS`, `KAFKA_FLUSH_TIMEOUT_S`.

### Hành vi

- Đọc normalized Parquet theo `repo=<id>/year=<YYYY>/week_start=<YYYY-MM-DD>`;
  bộ nhớ chặn theo tuần, không dùng Spark.
- Sắp commit theo `(committed_at, commit_hash)`; file-change theo `file_path`.
- Chỉ phát commit có ≥ 1 file-change hợp lệ; commit không còn file-change bị bỏ
  (đếm `skipped_commits`).
- Fail rõ khi: file-change mồ côi (không có commit metadata), trùng khóa,
  `schema_version != 1`, `added/deleted` một NULL một số.
- `event_id`:
  - commit: `sha256(repo_id:commit_hash:commit)` → `sha256:<hex>`;
  - file-change: `sha256(repo_id:commit_hash:file_path)`.
- Key = `repo_id`; `schema_version=1`; `produced_at` ms UTC; `committed_at` giây UTC.
- `is_bugfix = NULL` nếu feed NULL; không phát label event (GAP-06).
- Producer mặc định `enable.idempotence=true`, `acks=all`, retries > 0.

### Ví dụ event

```json
{
  "event_type": "commit",
  "event_id": "sha256:<64-hex>",
  "schema_version": 1,
  "produced_at": "2026-01-06T10:16:00.123Z",
  "repo_id": "sqlite_sqlite",
  "payload": {
    "commit_hash": "0f1a2b3c...",
    "parent_hashes": ["..."],
    "committed_at": "2026-01-06T10:15:00Z",
    "author_name": "Alice",
    "author_email": "alice@example.com",
    "subject": "fix: handle null pointer in parser",
    "body": ""
  }
}
```

```json
{
  "event_type": "file_change",
  "event_id": "sha256:<64-hex>",
  "schema_version": 1,
  "produced_at": "2026-01-06T10:16:00.123Z",
  "repo_id": "sqlite_sqlite",
  "payload": {
    "commit_hash": "0f1a2b3c...",
    "file_path": "src/vdbe.c",
    "committed_at": "2026-01-06T10:15:00Z",
    "author_name": "Alice",
    "author_email": "alice@example.com",
    "added_lines": 12,
    "deleted_lines": 3,
    "loc_after": 4210,
    "loc_confident": true,
    "is_bugfix": null,
    "churn_type": null
  }
}
```

Tạo topic (một lần):

```bash
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --if-not-exists --topic commits.raw --partitions 1 --replication-factor 1
```

### Kiểm chứng đã chạy

- `pytest tests/ingestion/test_kafka_producer.py -q` → **18 passed**.
- `pytest tests/ingestion/test_kafka_producer.py tests/ingestion/test_kafka_producer_integration.py -q`
  với `KAFKA_INTEGRATION=1` → **19 passed** (1 integration).
- Integration test trên Kafka thật (`apache/kafka:3.8.0`, topic tạm):
  - tạo topic 1 partition, phát 1 commit + 2 file-change;
  - consumer nhận đúng thứ tự `commit` → `a.py` → `b.py`;
  - key = `b"r1"`; 3 `event_id` khác nhau; topic bị xóa sau test.
- `pytest tests/ingestion/test_normalization.py -q` (regression sau khi tách `columns.py`)
  → **7 passed** (197s).
- Không chạy producer trên repo thật/lớn.

### Deviations / lưu ý

- `--mode incremental` chưa khác `bootstrap`: normalized feed chưa có delta (GAP-25).
  CLI log cảnh báo; không tự lọc delta.
- Không tuyên bố exactly-once end-to-end: idempotent producer + `event_id` deterministic
  để consumer dedupe; delivery vẫn at-least-once.
- Producer đọc cả repo khi được chọn; chưa có watermark/late-event (GAP-18, STR-01).
- Windows console: CLI tự `reconfigure` stdout/stderr sang UTF-8 để tránh
  `UnicodeEncodeError` với tiếng Việt.
- `confluent-kafka` đã cài trong `ingestion/.venv` và `processing/.venv` để chạy test.

### Handoff cho STR-01

- Topic `commits.raw`, key `repo_id`; hai `event_type`.
- Parse theo `schema_version=1`; validate envelope + payload.
- `file_change.payload.is_bugfix` có thể `NULL`; khi chưa có label, ghi `NULL`.
- `commit` event cung cấp `subject`/`body` cho classifier; không ghi vào `file_changes`.
- Dedupe theo `(repo_id, commit_hash, file_path)`; có thể dùng `event_id` để dedupe sớm.