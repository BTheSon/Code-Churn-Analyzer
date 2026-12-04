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

- **GAP-05 (BLOCKING):** envelope cuối cùng.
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
