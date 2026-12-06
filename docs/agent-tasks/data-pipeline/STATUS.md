# STATUS — Task Pack Data Pipeline

- Cập nhật: 2026-12-06
- Nguồn trạng thái: task file §18 (nếu có), `handoffs/<TASK-ID>.md`, GAP Register, git history.
- Không đánh dấu `COMPLETED` nếu còn GAP blocking chưa có quyết định.

## 1. Bảng trạng thái

| Task | Status | Evidence | Blocking GAP | Handoff |
|---|---|---|---|---|
| `ING-01` | `COMPLETED` | Commit `c09f9a7`; `ingestion/extractor.py`; `tests/ingestion/test_extractor_incremental.py`; handoff claims 16 passed | — | task §18 |
| `ING-02` | `PARTIALLY_COMPLETED` | Commit `25270b6`; `ingestion/normalization/`; `tests/ingestion/test_normalization.py`; handoff claims 7 passed | GAP-19, GAP-25 | task §18 |
| `KFK-01` | `NOT_STARTED` | Không có producer/Kafka code | GAP-05, GAP-06 | — |
| `STR-01` | `NOT_STARTED` | Không có `readStream`/`writeStream`/`foreachBatch` | GAP-18, GAP-06 | — |
| `CH-01` | `NOT_STARTED` | Không có `storage/clickhouse/sink/`; DDL cũ vẫn là baseline | GAP-23 (non-blocking), GAP-09 | — |
| `SYNC-01` | `NOT_STARTED` | Không có `tools/ch_sync/` | GAP-21, GAP-22 (đã chốt), CH-01 chưa xong | — |
| `MET-01` | `NOT_STARTED` | Có transform batch cũ `processing/metrics.py`/`entropy.py`, chưa có runner/CH output theo task | GAP-10..13 | — |
| `ML-01` | `NOT_STARTED` | Không có classifier/artifact | GAP-06, GAP-17 | — |
| `ML-02` | `NOT_STARTED` | Không có risk dataset/percent-rank | GAP-14..16 | — |
| `ML-03` | `NOT_STARTED` | Không có training/artifact | GAP-17 | — |
| `ML-04` | `NOT_STARTED` | Không có inference/`file_week_risk` writer | GAP-16..18 | — |

## 2. Ghi chú theo task

### ING-01 — COMPLETED

- `GAP-20` đã chốt bằng `DEC-15`.
- Incremental raw extraction, state atomic, delta, rewrite detection, `--force-full`.
- Handoff trong task §18.
- Chưa chạy ingestion thật trên repo lớn.

### ING-02 — PARTIALLY_COMPLETED

- Đã port normalization/LOC/cleaning/feed; test so sánh với `processing`.
- **Chưa đủ `COMPLETED`** vì:
  - `GAP-19` (whitespace-only, gộp rename) còn blocking.
  - `GAP-25` (tiêu thụ delta incremental) còn blocking.
  - FR-04 chưa hoàn tất.
- Code đã commit `25270b6`; handoff gốc đã commit, bản sửa trạng thái đang ở working tree.
- Handoff cũ ghi `COMPLETED cho phạm vi độc lập`; theo skill hiện hành đổi thành `PARTIALLY_COMPLETED` để phản ánh đúng GAP blocking.

### Các task còn lại — NOT_STARTED

- Không có handoff `## 18`.
- Không có code/interface tương ứng trong repo.
- Khi bắt đầu, phải chạy GAP preflight trước; nếu GAP blocking chưa chốt thì chỉ làm phần độc lập và ghi `BLOCKED`/`PARTIALLY_COMPLETED`.

## 3. Quy tắc cập nhật

1. Khi task đổi trạng thái, cập nhật bảng này và Handoff tương ứng.
2. Chỉ dùng các status: `COMPLETED`, `PARTIALLY_COMPLETED`, `BLOCKED`, `NOT_STARTED`.
3. `AWAITING_USER_DECISION` là lý do block, ghi kèm status.
4. Không đổi `NOT_STARTED` → `COMPLETED` nếu chưa có AC/check/handoff.
5. Không đổi GAP `OPEN` → `CONFIRMED` nếu chưa có DEC-xx.
