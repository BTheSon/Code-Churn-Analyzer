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

> Cập nhật 2026-12-09: **GAP-23 được chấp nhận non-blocking bởi DEC-20**.

- **GAP-23 (accepted non-blocking — DEC-20):** giữ `AggregateFunction(uniqExact, String)`.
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

---

## 18. Handoff — CH-01 (2026-12-09)

**Outcome:** `COMPLETED` — DDL + sink library đã xong; unit test và integration
test trên ClickHouse 24.3 (container `clickhouse/clickhouse-server:24.3`) đều pass.

### GAP preflight (DEC-16)

| GAP | Trạng thái | Ảnh hưởng AC | Blocking? | Cần quyết định | Phần độc lập |
|---|---|---|---|---|---|
| GAP-23 | CONFIRMED (DEC-20) | aggregate state `daily_activity` | Không | — | Giữ `AggregateFunction(uniqExact)` |
| GAP-07/08 | RESOLVED (DEC-09/10/13) | 3 mode, MV, rebuild | Không | — | Toàn bộ sink |
| GAP-09 | RESOLVED (DEC-11/12) | nullable, partition, ledger | Không | — | DDL |
| GAP-10..13 | GAP-10 OPEN; 11..13 RESOLVED (DEC-18) | sink chỉ ghi NULL cho cột nullable | Không | — | Sink không tính metric |
| GAP-17 | RESOLVED (DEC-19) | `model_version` do caller | Không | — | Sink nhận chuỗi |

Kết luận: không còn GAP blocking cho CH-01.

### File thay đổi

- `storage/clickhouse/init.sql` — DDL canonical mới:
  - `added_lines`/`deleted_lines` → `UInt64`;
  - `loc_after` → `Nullable(Int64)`; `is_bugfix` → `Nullable(Bool)`;
  - `churn_rel`/`delete_ratio`/`entropy_contrib` → `Nullable(Float64)`;
  - thêm `repo_week_entropy.entropy_raw`;
  - partition tháng cho `file_week_metrics`, `file_week_risk`, `repo_week_entropy`,
    `daily_activity`;
  - thêm `_sync_ledger`.
- `storage/clickhouse/sink/` (mới):
  - `errors.py` — mã lỗi ổn định (`WRITER_BUSY`, `STALE_SOURCE`, ...).
  - `tables.py` — spec 5 bảng, khóa logic, cột bắt buộc/optional, staging.
  - `values.py` — chuẩn hóa/validate giá trị, scope, SQL literal.
  - `client.py` — `ClickHouseClient` protocol + `HttpClickHouseClient` (HTTP, stdlib).
  - `schema.py` — đọc `init.sql`, tạo staging bằng `CREATE TABLE ... AS`.
  - `ledger.py` — đọc/ghi ledger, writer-busy, stale-source, clock đơn điệu.
  - `sink.py` — `ClickHouseSink` + `BatchHandle` + `LoadResult`.
  - `__init__.py` — public API.
- `storage/__init__.py`, `storage/clickhouse/__init__.py` — package import.
- `storage/clickhouse/README.md` — hướng dẫn API, mode, ledger, schema, test.
- `tests/storage/test_clickhouse_sink_unit.py` — 16 test với fake client.
- `tests/storage/test_clickhouse_sink_integration.py` — 7 test với ClickHouse thật
  (gate bằng `CLICKHOUSE_INTEGRATION=1`).
- Task Pack: `DEC-17..20`, cập nhật register/contracts/README/STATUS.

### Sink API

- `ensure_schema()`
- `begin_batch(batch_id, source, source_version, scope, mode, target_table="file_changes", checksum="", force=False)`
- `load_file_changes(handle, rows, mode=None, rebuild_daily=True)`
- `replace_table_scope(handle, table, rows)`
- `rebuild_daily_activity(handle, months)`
- `commit_batch(handle)` / `fail_batch(handle, error)`

`rows` nhận list dict, iterable dict, hoặc Spark DataFrame/Row
(`toLocalIterator`/`collect`). Sink không import `processing`/`ingestion`/`api`.

### Ba mode

- `append_new` (`file_changes`): staging → `LEFT ANTI JOIN` theo
  `(repo, commit_hash, file_path)` → insert; MV `daily_activity` tự chạy.
- `upsert_partition` (`file_changes`): staging = batch + `file_changes FINAL`
  của tháng → `REPLACE PARTITION`; rebuild `daily_activity` theo tháng.
- `replace_scope` (`file_changes`, `file_week_metrics`, `file_week_risk`,
  `repo_week_entropy`): staging = batch + phần ngoài scope trong tháng →
  `REPLACE PARTITION`; rebuild daily nếu là `file_changes`.

### Đọc dữ liệu

- 4 bảng `ReplacingMergeTree`: đọc bằng `FINAL`/`argMax(updated_at)`.
- `daily_activity`: `uniqExactMerge(commits)`, `sum(added)`, `sum(deleted)`.

### Kiểm chứng đã chạy

- `.\processing\.venv\Scripts\python.exe -m pytest tests\storage -q`
  (unit, fake client) → `16 passed`.
- `.\processing\.venv\Scripts\python.exe -m pytest tests\storage -q` với
  `CLICKHOUSE_INTEGRATION=1` (ClickHouse 24.3 thật) → **`23 passed`**
  (16 unit + 7 integration).
- `.\processing\.venv\Scripts\python.exe -m compileall -q storage tests\storage`
  → OK.
- `load_init_sql()` tách đúng 7 câu lệnh (5 bảng + MV + ledger).

Integration test đã kiểm chứng trên ClickHouse 24.3:

- `init.sql` + staging tạo được (`ensure_schema`).
- `append_new`: cùng batch → skip; batch khác cùng dữ liệu → anti-join ghi 0;
  MV `daily_activity` không cộng lặp.
- `upsert_partition`: bản mới theo `updated_at` thắng; rebuild `daily_activity`
  đúng tháng.
- `replace_scope`: chỉ thay scope được chỉ định, repo khác không đổi.
- Thiếu cột bắt buộc → `failed` ledger; `STALE_SOURCE`; `WRITER_BUSY`;
  crash giả lập giữa load và commit → rerun an toàn.
- Không chạy `test_dedupe.sql` vì script đó `TRUNCATE` bảng canonical của
  database đang dùng; integration test đã bao phủ hành vi MV/ReplacingMergeTree.

### Deviations / lưu ý

- Bảng staging không khai báo trong `init.sql` mà do `ensure_schema()` tạo bằng
  `CREATE TABLE IF NOT EXISTS <staging> AS <target>` (đúng contract §9.2, bảo đảm
  cùng engine/partition/khóa).
- Sink dùng HTTP interface + `urllib` thay vì thêm dependency Python, để chạy
  được trong mọi venv hiện có. Đây là chi tiết implementation, không đổi contract.
- Với `upsert_partition`/`replace_scope`, partition tháng có thể còn nhiều bản vật
  lý cùng khóa; `FINAL` chọn `updated_at` lớn nhất. `rebuild_daily_activity` cũng
  đọc `file_changes FINAL` nên tổng daily không cộng lặp.
- `rows_written` của mode replace là số dòng logic trong batch. Với `append_new`,
  sink đếm anti-join trước khi insert: `X-ClickHouse-Summary.written_rows` cộng cả
  hàng MV ghi vào `daily_activity` nên không dùng trực tiếp được (phát hiện khi
  chạy integration test).
- Ledger có clock đơn điệu trong process để tránh tie `updated_at` ở mili-giây;
  giả định một writer trên mỗi scope (đúng DEC-14).
- Chưa chạy migration trên bất kỳ database chia sẻ nào.

### Handoff cho task sau

- `STR-01`: tạo handle với `source="spark_stream"`, `target_table="file_changes"`,
  mode `append_new`; truyền `batch_id` ổn định từ `foreachBatch`; `is_bugfix=NULL`
  khi chưa có label; gọi `commit_batch` sau khi `load_file_changes` thành công.
- `MET-01`: mode `replace_scope` cho `file_week_metrics`/`repo_week_entropy`,
  `scope={"weeks": [...]}`; cột `delete_ratio` để `None` (GAP-10).
- `ML-04`: mode `replace_scope` cho `file_week_risk`, `model_version` theo DEC-19.
- `SYNC-01`: dùng cùng sink; `batch_id`/`checksum` từ manifest; `source="parquet_sync"`;
  xử lý `STALE_SOURCE`/`WRITER_BUSY`/`LEDGER_CONFLICT`.