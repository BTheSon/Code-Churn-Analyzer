# Contract — Normalized Commit Record

## 1. Mục đích

Định nghĩa bản ghi commit đã chuẩn hóa, đi kèm file-change feed, để `KFK-01` phát event `commit` và `ML-01` có commit message.

Contract này bổ sung cho `normalized-file-change-contract.md`; không thay thế.

## 2. Nguồn

- Parser dataset `commits` (`ingestion/scripts/parser/src/schema.rs`):
  - `repo`, `commit_hash`, `parent_hashes`, `author_date`, `author_name`, `author_email`, `subject`, `body`.
- Cleaning (`ING-02`): chỉ giữ commit còn ít nhất một file-change hợp lệ, khớp `data/cleaned/commits`.

## 3. Trường

| Trường | Kiểu logic | Bắt buộc | Quy tắc |
|---|---|---|---|
| `repo_id` | String | Có | `owner_name` |
| `commit_hash` | String | Có | Full hash |
| `parent_hashes` | Array<String> | Có | Có thể rỗng (root) |
| `committed_at` | Timestamp UTC | Có | Author date |
| `author_name` | String | Có | Có thể rỗng |
| `author_email` | String | Có | Có thể rỗng; lowercase |
| `subject` | String | Có | Có thể rỗng |
| `body` | String | Có | Có thể rỗng |
| `schema_version` | UInt32 | Có | Hiện `1` |
| `updated_at` | Timestamp ms UTC | Có | Thời điểm tạo bản ghi |

Khóa logic: `(repo_id, commit_hash)`.

## 4. Quan hệ với file-change

- Mỗi `commit` event phải được phát **trước** các `file_change` event cùng `commit_hash`.
- Chỉ phát commit event cho commit còn ít nhất một file-change hợp lệ (khớp tập `cleaned/commits`).
- `committed_at` của commit và file-change phải giống nhau.
- `repo_id` giống nhau.

## 5. Merge/empty commit

- Merge commit bị loại khỏi `file_changes`; không phát commit event nếu không còn file-change hợp lệ.
- Commit rỗng không có file-change; không phát.
- Nếu một commit chỉ có file bị lọc (bot/ignored/binary/0-line), không phát commit event.

## 6. Dùng bởi

- `KFK-01`: tạo `commit` event.
- `STR-01`: nhận event `commit` (cho label/classifier).
- `ML-01`: dùng `subject`/`body` để train/inference.

## 7. Bất biến

- Không có `(repo_id, commit_hash)` trùng trong một feed.
- `committed_at` UTC.
- `subject`/`body` giữ nguyên text (đã escape lossless nếu cần).
- Không đổi tên trường khi chưa tăng `schema_version`.

## 8. Ví dụ

```json
{
  "repo_id": "sqlite_sqlite",
  "commit_hash": "0f1a2b3c...",
  "parent_hashes": ["..."],
  "committed_at": "2026-01-06T10:15:00Z",
  "author_name": "Alice",
  "author_email": "alice@example.com",
  "subject": "fix: handle null pointer in parser",
  "body": "",
  "schema_version": 1,
  "updated_at": "2026-01-06T10:16:00.123Z"
}
```
