# CH-01 — ClickHouse Schema and Shared Sink

## 1. Objective

Cập nhật ClickHouse DDL canonical và xây dựng sink library idempotent dùng chung cho:

- Spark/ML direct writer.
- Tool ẩn `tools/ch_sync` (Parquet → ClickHouse).

## 2. Background

`storage/clickhouse/init.sql` đã có 5 bảng + MV `daily_activity_mv`, nhưng:

- Chưa có writer/loader.
- Kiểu nullable lệch output processing (`loc_after` âm/NULL, `churn_rel` NULL).
- `file_week_metrics` thiếu `entropy_raw`; `daily_activity` chưa partition.
- Chưa có ledger/staging chống ghi lặp.
- `test_dedupe.sql` chứng minh ReplacingMergeTree/MV nhưng là test thủ công, destructive.

Thiết kế §2.3.3 yêu cầu chiến lược idempotency riêng, không dựa riêng vào `dropDuplicates` + `ReplacingMergeTree`.

## 3. Source of Truth

- `docs/Phan_tich_thiet_ke_he_thong.md` §2.3.3, §2.4.2, §2.5.1.
- `docs/DDD.md` §2–§7, DB-04, DB-05.
- `docs/ghi_chu_ky_thuat.md` §5.2.
- `contracts/clickhouse-schema-contract.md`.
- `contracts/clickhouse-sink-contract.md`.
- `03-decision-log.md` DEC-09..DEC-14.

## 4. Current State

**Existing files**

- `storage/clickhouse/init.sql`.
- `storage/clickhouse/test_dedupe.sql`.
- `api/app/main.py` đọc 5 bảng.
- `deploy/docker-compose.yml` có ClickHouse 24.3.

**Existing DDL**

- 5 bảng, `ReplacingMergeTree(updated_at)`, `file_changes` partition tháng.
- `daily_activity` `AggregatingMergeTree` + MV.
- `init.sql` chưa được mount trong compose.

**Unknowns**

- Hành vi `REPLACE PARTITION` với MV trên ClickHouse 24.3 (Stage 3 kiểm chứng).
- Aggregate state DB-04 (GAP-23).
- Migration strategy cho dữ liệu đã có.

## 5. Scope

- Cập nhật `storage/clickhouse/init.sql` theo contract:
  - nullable/kiểu mới;
  - partition tháng cho bảng tuần/ngày;
  - `entropy_raw`;
  - `_sync_ledger`;
  - `*_staging`.
- Tạo package `storage/clickhouse/sink/`:
  - `ClickHouseSink` với begin/load/replace/commit/fail.
  - 3 mode: `append_new`, `upsert_partition`, `replace_scope`.
  - Ledger checks.
  - `rebuild_daily_activity`.
  - Scope/concurrency checks.
- Test:
  - unit với mock client;
  - integration với ClickHouse container nếu có;
  - idempotency/replay/crash giả lập.
- Tạo README trong `storage/clickhouse/` hướng dẫn migration/recreate.

## 6. Out of Scope

- Spark/Kafka/Parquet adapter.
- Metric formulas.
- ML artifact.
- API endpoints.
- Chạy migration trên dữ liệu chia sẻ/production.

## 7. Input Contract

- DDL contract `clickhouse-schema-contract.md`.
- Sink contract `clickhouse-sink-contract.md`.
- Caller cung cấp:
  - `batch_id`, `source`, `source_version`, `scope`, `mode`;
  - DataFrame/rows đã đúng schema logic;
  - table/key.

## 8. Output Contract

- DDL áp dụng được trên ClickHouse 24.3.
- Sink API ổn định cho STR-01/MET-01/ML-04/SYNC-01.
- Ledger/staging hoạt động.
- Không có business logic trong sink.
- Read semantics được ghi rõ (`FINAL`/`argMax`, `uniqExactMerge`).

## 9. Functional Requirements

1. `ensure schema`: tạo bảng/MV/ledger/staging nếu chưa có.
2. `begin_batch`: ghi ledger `received`.
3. `load`:
   - `append_new`: anti-join key.
   - `upsert_partition`: dựng lại tháng.
   - `replace_scope`: dựng lại partition tháng theo scope.
4. `rebuild_daily_activity(months)`.
5. `commit_batch`: ledger `committed`.
6. `fail_batch`: ledger `failed` + error.
7. Idempotency: cùng batch+checksum → skip.
8. Stale/concurrency checks.
9. Log/observability.
10. Không tự chọn metric/null semantics.

## 10. Technical Constraints

- ClickHouse 24.3; SQL cú pháp phải kiểm chứng.
- Không dùng `FINAL` toàn bảng nếu scope hẹp; dùng partition pruning.
- `REPLACE PARTITION` phải cùng partition key/shape.
- Staging truncate trước batch.
- Không chạy `TRUNCATE` bảng chính.
- Không ghi trực tiếp vào `daily_activity` khi append (để MV).
- Không dùng `DELETE` toàn bảng.
- `updated_at` DateTime64(3).
- Sink không import processing/ingestion/api.

## 11. Integration Requirements

- STR-01/MET-01/ML-04 gọi sink.
- SYNC-01 gọi sink + registry.
- API đọc nullable/aggregate đúng.
- `test_dedupe.sql` có thể cần cập nhật theo DDL mới.

## 12. Error Handling and Recovery

| Tình huống | Hành vi |
|---|---|
| Bảng chưa có | `ensure schema` tạo |
| Ledger committed | Skip |
| Checksum khác | Fail |
| Writer busy | `WRITER_BUSY` |
| Replace lỗi | Ledger failed; rerun |
| Crash sau replace | Rerun replace |
| Daily rebuild lỗi | Ledger failed; rerun |
| Schema cũ | Migration/recreate; không tự xóa |

## 13. GAPs and Open Decisions

- **GAP-23:** aggregate state `daily_activity`; giữ DDL hiện tại, ghi rõ.
- **GAP-07/08:** đã chốt DEC-09..14.
- **GAP-09:** nullable/mapping; task này thực thi.
- **GAP-10..13:** cột nullable; sink không điền giá trị.
- **GAP-17:** `model_version` do caller.

## 14. Acceptance Criteria

- [ ] `init.sql` áp dụng được trên ClickHouse 24.3.
- [ ] 5 bảng + MV + ledger + staging đúng contract.
- [ ] Sink chạy 3 mode với fixture.
- [ ] Cùng batch hai lần không nhân đôi.
- [ ] Crash giả lập giữa replace/ledger → rerun an toàn.
- [ ] `append_new` không làm MV cộng lặp.
- [ ] `replace_scope` không đụng scope khác.
- [ ] `rebuild_daily_activity` đúng tháng.
- [ ] Stale/writer-busy checks.
- [ ] Không có business logic trong sink.
- [ ] Test đã chạy (hoặc ghi rõ nếu thiếu môi trường).

## 15. Definition of Done

- DDL + sink code + test.
- README trong `storage/clickhouse/` hướng dẫn migrate/recreate.
- Không chạy migration trên dữ liệu chia sẻ.
- Handoff ghi:
  - DDL thay đổi,
  - API sink,
  - mode,
  - test,
  - cách áp dụng schema,
  - GAP-23.

## 16. Handoff Requirements

- File thay đổi.
- DDL/migration.
- Sink API + ví dụ.
- Test command/result.
- Read semantics.
- Contract status.

## 17. Context for a Fresh Coding Session

Bạn đang xây tầng persistence ClickHouse. Đọc `contracts/clickhouse-schema-contract.md`, `contracts/clickhouse-sink-contract.md`, `storage/clickhouse/init.sql`, `test_dedupe.sql`, và `docs/ghi_chu_ky_thuat.md` §5.2. Mục tiêu là DDL đúng + sink idempotent dùng chung, không chứa metric. Không chạy migration trên dữ liệu thật. `daily_activity` dùng MV cho append, rebuild theo tháng cho replace.
