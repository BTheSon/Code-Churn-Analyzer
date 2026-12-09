# Contract — Kafka Event

## 1. Mục đích

Định nghĩa message trên topic `commits.raw` giữa `ING-02`/`KFK-01` và `STR-01`.

Topic name `commits.raw` lấy từ `deploy/README.md` (CONFIRMED). Phần envelope/field chi tiết đã được chốt bởi **DEC-17** (2026-12-09), trước đó là đề xuất cho GAP-05.

## 2. Topic và key

| Thuộc tính | Giá trị |
|---|---|
| Topic | `commits.raw` |
| Partitions (dev) | 1 |
| Replication factor (dev) | 1 |
| Key | `repo_id` |
| Ordering | Trong một partition/key, giữ thứ tự producer |
| Retention | Theo cấu hình Kafka; chưa chốt |

- Key `repo_id` bảo đảm event của cùng repo đi cùng partition.
- Producer phải gửi `commit` event **trước** các `file_change` event của cùng commit.
- Không dựa vào thứ tự Kafka để tính LOC; LOC đã tính trước khi phát.

## 3. Envelope chung

```json
{
  "event_type": "file_change",
  "event_id": "sha256:...",
  "schema_version": 1,
  "produced_at": "2026-01-06T10:16:00.123Z",
  "repo_id": "sqlite_sqlite",
  "payload": { }
}
```

| Trường | Kiểu | Bắt buộc | Quy tắc |
|---|---|---|---|
| `event_type` | String | Có | `commit` hoặc `file_change` |
| `event_id` | String | Có | Deterministic; chống trùng khi retry |
| `schema_version` | Integer | Có | Hiện `1` |
| `produced_at` | Timestamp UTC | Có | Thời điểm producer phát |
| `repo_id` | String | Có | `owner_name` |
| `payload` | Object | Có | Theo event type |

`event_id` gợi ý:

- `commit`: `sha256(repo_id + ":" + commit_hash + ":commit")`
- `file_change`: `sha256(repo_id + ":" + commit_hash + ":" + file_path)`

## 4. Event `commit`

```json
{
  "event_type": "commit",
  "event_id": "sha256:...",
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

| Trường payload | Kiểu | Bắt buộc | Quy tắc |
|---|---|---|---|
| `commit_hash` | String | Có | Full hash |
| `parent_hashes` | Array<String> | Có | Có thể rỗng (root) |
| `committed_at` | Timestamp UTC | Có | Author date |
| `author_name` | String | Có | Có thể rỗng |
| `author_email` | String | Có | Có thể rỗng; lowercase |
| `subject` | String | Có | Có thể rỗng |
| `body` | String | Có | Có thể rỗng |

## 5. Event `file_change`

```json
{
  "event_type": "file_change",
  "event_id": "sha256:...",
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

| Trường payload | Kiểu | Nullable | Quy tắc |
|---|---|---|---|
| `commit_hash` | String | Không | Khóa |
| `file_path` | String | Không | Path đích đã chuẩn hóa |
| `committed_at` | Timestamp UTC | Không | Author date |
| `author_name` | String | Không | Có thể rỗng |
| `author_email` | String | Không | Có thể rỗng; lowercase |
| `added_lines` | UInt64 | Có | NULL = binary (nhưng binary thường bị lọc) |
| `deleted_lines` | UInt64 | Có | NULL = binary |
| `loc_after` | Int64 | Có | Có thể âm |
| `loc_confident` | Boolean | Có | Mặc định true nếu không có |
| `is_bugfix` | Boolean | Có | NULL = chưa phân loại |
| `churn_type` | String | Có | NULL/chuỗi rỗng |

Khóa logic: `(repo_id, commit_hash, file_path)`.

## 6. Producer

- Thư viện: chưa chốt (đề xuất `confluent-kafka` hoặc `kafka-python`).
- Cấu hình tối thiểu:
  - `acks=all`
  - `enable.idempotence=true` nếu client hỗ trợ
  - retry có giới hạn + backoff
  - `linger.ms`/`batch.size` theo cấu hình
- Producer phải:
  - Serialize JSON UTF-8.
  - Gửi `commit` trước `file_change`.
  - Ghi log `event_id`, `repo_id`, `commit_hash`, `file_path`, partition/offset.
  - Không nuốt lỗi; batch lỗi phải báo và có thể retry.
- Không gửi record đã bị lọc (binary/bot/merge/ignored path) trừ khi contract khác.

## 7. Consumer `STR-01`

- Parse theo `schema_version`.
- Validate envelope + payload.
- `dropDuplicates` theo `(repo_id, commit_hash, file_path)`.
- Có thể dùng `event_id` để dedupe sớm.
- Event `commit` dùng cho classifier/label; event `file_change` dùng ghi `file_changes`.
- Nếu `schema_version` không hỗ trợ: fail rõ ràng/quarantine, không đoán.

## 8. Label `is_bugfix`

- Chưa chốt transport (GAP-06).
- Trong phạm vi contract này, `file_change.payload.is_bugfix` có thể NULL.
- Không thêm `commit_labels` event vào contract khi chưa có quyết định.
- Nếu chọn compacted topic/bảng sau này, phải cập nhật contract + `schema_version`.

## 9. Tương thích

- Thêm field optional: compatible.
- Đổi field/kiểu/nghĩa: breaking; tăng `schema_version`.
- Consumer phải bỏ qua field lạ nếu optional.
- Không đổi `repo_id`/`committed_at` khi chưa có quyết định.

## 10. Lỗi và phục hồi

| Tình huống | Hành vi |
|---|---|
| Kafka không sẵn sàng | Retry có backoff; fail batch sau ngưỡng |
| Serialize lỗi | Fail record, log, không gửi partial |
| Gửi thành công nhưng ack mất | Retry; `event_id` giúp consumer dedupe |
| Event sai schema | Consumer quarantine/fail; không ghi CH |
| Trùng event | Consumer dedupe theo khóa/event_id |

## 11. Ví dụ key/partition

```text
key = "sqlite_sqlite"
partition = hash(key) % partitions
```

Với 1 partition dev, mọi event vào cùng partition; vẫn giữ key để mở rộng.
