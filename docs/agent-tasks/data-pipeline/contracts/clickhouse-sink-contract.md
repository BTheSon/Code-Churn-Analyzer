# Contract — ClickHouse Sink

## 1. Mục đích

Định nghĩa lớp ghi idempotent dùng chung cho:

- Spark/ML **direct writer** (theo thiết kế §2.3.1/§2.3.3).
- Tool ẩn `tools/ch_sync` (Parquet → ClickHouse).

Contract này giải quyết GAP-07/08: không dựa riêng vào `dropDuplicates` + `ReplacingMergeTree`, không để MV cộng lặp khi replay.

## 2. Vị trí và ranh giới

- Code: `storage/clickhouse/sink/` (Python package).
- Không chứa công thức churn/entropy/risk.
- Không đọc Kafka/Git/Parquet; caller truyền DataFrame hoặc staged rows.
- Không phụ thuộc `processing`/`ingestion`/`api`.
- Có thể dùng bởi `processing` và `tools/ch_sync`.

API khái niệm:

```python
class ClickHouseSink:
    def begin_batch(batch_id, source, source_version, scope, mode) -> BatchHandle
    def load_file_changes(handle, df_or_rows, mode) -> LoadResult
    def replace_table_scope(handle, table, df_or_rows) -> LoadResult
    def rebuild_daily_activity(handle, months) -> LoadResult
    def commit_batch(handle) -> None
    def fail_batch(handle, error) -> None
```

Tên hàm có thể khác, nhưng contract hành vi phải giữ.

## 3. Batch và scope

- `batch_id`: deterministic, duy nhất cho một lần ghi logic.
  - Spark: `spark:<query_id>:<batchId>` (hoặc hash tương đương).
  - Sync: hash manifest/checksum.
- `source`: `spark_stream` hoặc `parquet_sync`.
- `source_version`: thời điểm/phiên bản dữ liệu nguồn; dùng chống ghi đè cũ.
- `scope`:
  - `file_changes`: danh sách tháng hoặc `(repo, commit_hash)`.
  - Bảng tuần: `(repo, week_start)`.
  - `daily_activity`: tháng.
- `scope_hash`: hash canonical của scope.

## 4. Ba mode

### 4.1. `append_new`

Dùng cho `file_changes` khi batch chỉ có commit mới.

```text
1. Load batch vào file_changes_staging.
2. Anti-join với file_changes theo (repo, commit_hash, file_path).
3. INSERT phần chưa tồn tại vào file_changes.
4. MV daily_activity_mv tự chạy.
5. Ledger committed.
```

- Không insert lại key đã có → MV không cộng lặp.
- Nếu key đã có nhưng `updated_at` mới hơn: `append_new` **không** cập nhật; phải dùng `upsert_partition`.

### 4.2. `upsert_partition`

Dùng khi có bản ghi sửa/đến muộn cho `file_changes`.

```text
1. Xác định các tháng bị ảnh hưởng từ batch.
2. Truncate file_changes_staging.
3. Với mỗi tháng:
   - Lấy existing rows của tháng từ file_changes.
   - Union với batch rows.
   - Dedup theo key, giữ updated_at lớn nhất.
   - Ghi vào staging partition tháng.
4. ALTER TABLE file_changes REPLACE PARTITION <month> FROM file_changes_staging.
5. Rebuild daily_activity cho các tháng bị ảnh hưởng.
6. Ledger committed.
```

- `REPLACE PARTITION` thay nguyên partition; không phụ thuộc MV.
- Phải dùng `FINAL`/`argMax` khi đọc existing rows để chọn phiên bản mới nhất.
- Không chạy đồng thời với writer khác trên cùng tháng.

### 4.3. `replace_scope`

Dùng cho `file_week_metrics`, `repo_week_entropy`, `file_week_risk`, và bootstrap Parquet.

```text
1. Validate batch chứa đủ scope.
2. Xác định các tháng chứa scope.
3. Với mỗi tháng:
   - Lấy existing rows của tháng ngoài scope.
   - Union với batch rows.
   - Ghi staging partition tháng.
4. REPLACE PARTITION.
5. Ledger committed.
```

- Batch **phải** là snapshot đầy đủ của scope; nếu chỉ là delta, dữ liệu ngoài delta sẽ mất.
- `repo_week_entropy` scope theo `(repo, week_start)`; batch phải có đủ các tuần trong scope.
- `file_week_risk` tương tự.

## 5. Ledger

Xem `clickhouse-schema-contract.md` §9.1.

Quy tắc:

- Trước khi làm: insert/merge ledger `status=received`.
- Khi bắt đầu ghi: `status=staging`.
- Sau khi replace/insert thành công: `status=committed`, `rows_written`, `finished_at`.
- Lỗi: `status=failed`, `error`.
- Nếu ledger đã `committed` với cùng `batch_id` + `checksum` → skip.
- Cùng `batch_id` nhưng checksum khác → fail.
- Ledger là `ReplacingMergeTree(updated_at)`; đọc bằng `FINAL`/`argMax`.

## 6. `daily_activity` rebuild

Sau `upsert_partition` hoặc bất kỳ thay đổi `file_changes` bằng replace:

```sql
INSERT INTO daily_activity_staging
SELECT
    repo,
    toDate(committed_at) AS day,
    author_email,
    max(author_name),
    uniqExactState(commit_hash),
    sum(added_lines),
    sum(deleted_lines)
FROM file_changes FINAL
WHERE toYYYYMM(committed_at) = <month>
GROUP BY repo, day, author_email;

ALTER TABLE daily_activity
REPLACE PARTITION <month> FROM daily_activity_staging;
```

- Rebuild theo tháng bị ảnh hưởng.
- `daily_activity` phải có `PARTITION BY toYYYYMM(day)`.
- Nếu `FINAL` quá nặng, có thể dùng subquery `argMax`; tối ưu Stage 3.
- Append path không cần rebuild nếu MV đã chạy và không insert lặp.

## 7. Xung đột writer

- Một writer tại một thời điểm cho mỗi `scope_hash`.
- Trước khi ghi, kiểm tra ledger có batch `status IN ('received','staging')` cùng scope:
  - Nếu có → fail `WRITER_BUSY`.
- Sync tool kiểm tra `source_version`:
  - Nếu cũ hơn batch committed gần nhất → fail `STALE_SOURCE` trừ `--force`.
- Direct writer ưu tiên dữ liệu mới hơn; không ghi đè bằng Parquet cũ.
- Scheduler phải serialize hai writer; Task Pack không giả định distributed lock.

## 8. Retry và crash

| Crash point | Hành vi lần sau |
|---|---|
| Trước staging | Rerun; ledger received/staging |
| Sau staging, trước replace | Rerun; staging truncate/rewrite |
| Sau replace, trước ledger committed | Rerun; replace lại cùng scope (idempotent) |
| Sau ledger committed | Skip |
| Sau `file_changes` replace, trước daily rebuild | Rerun; rebuild lại tháng |
| Trong lúc rebuild daily | Rerun; replace lại partition daily |
| Sync batch lỗi schema | Fail; không ghi; quarantine manifest |

Không tuyên bố exactly-once end-to-end. Cam kết:

- At-least-once delivery.
- Idempotent writer theo `batch_id` + scope.
- Không cộng lặp MV khi append.
- Không để batch cũ ghi đè batch mới (trừ `--force`).

## 9. Validation trước khi ghi

- `batch_id`, `source`, `source_version`, `mode`, `scope` hợp lệ.
- Bảng/khóa/cột theo registry.
- `added_lines`/`deleted_lines` NULL hoặc >= 0, không lệch.
- `week_start` thứ Hai; `committed_at` trong tuần.
- `file_path` không rỗng.
- `replace_scope` có đủ dữ liệu scope.
- Checksum/row count khớp (nếu có).

## 10. Quan sát và log

- Log: `batch_id`, `source`, `table`, `mode`, `scope_hash`, `rows_in`, `rows_written`, `duration`, `status`.
- Không log email/author name đầy đủ nếu không cần.
- Có thể ghi ledger làm nguồn giám sát.
- Không ghi secret.

## 11. Test tối thiểu

- Chạy cùng batch hai lần → ledger skip, số dòng không đổi.
- Crash giả lập giữa replace và ledger → rerun không nhân đôi.
- `append_new` không làm MV cộng lặp.
- `upsert_partition` thay đúng tháng, không đụng tháng khác.
- `replace_scope` thay đúng `(repo, week_start)`, không đụng scope khác.
- Thiếu cột bắt buộc → fail, không ghi.
- Cột optional thiếu → NULL, không 0.
- `source_version` cũ → `STALE_SOURCE`.
- Hai writer cùng scope → `WRITER_BUSY`.

Không đánh giá performance/precision@k trong acceptance; đó là Stage 3.
