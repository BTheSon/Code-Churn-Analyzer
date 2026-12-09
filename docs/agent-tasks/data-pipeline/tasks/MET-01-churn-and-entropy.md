# MET-01 — Churn and Entropy Metrics

## 1. Objective

Tính `file_week_metrics` và `repo_week_entropy` từ `file_changes`, rồi:

- Ghi trực tiếp ClickHouse qua sink (direct path), và/hoặc
- Ghi Parquet cho `tools/ch_sync`/Big Data.

## 2. Background

`processing/metrics.py` và `processing/entropy.py` đã có transform batch thuần. `processing/build_metrics.py` chạy full/scoped trên Parquet. Task này đưa logic vào pipeline đích (streaming/batch runner), thêm output ClickHouse, nhưng **không tự chốt** các edge case đang mở.

## 3. Source of Truth

- `docs/giá trị cần tính.md` §1, §2, §4, §5, §6, §8, §9.
- `docs/Phan_tich_thiet_ke_he_thong.md` §2.4.2, §2.5.2.
- `docs/DDD.md` §3, §5.
- `docs/ghi_chu_ky_thuat.md` §5.5.
- `contracts/metrics-contract.md`.
- `contracts/clickhouse-schema-contract.md`.
- `contracts/clickhouse-sink-contract.md`.
- `processing/README.md` §4.4, §4.5, §6.3, §6.9, §6.10.

## 4. Current State

**Existing files**

- `processing/metrics.py`:
  - `build_file_week`, `deduplicate_file_changes`, `validate_file_changes`, `FILE_WEEK_COLUMNS`.
- `processing/entropy.py`:
  - `compute_entropy`, `attach_entropy_contrib`, `validate_entropy`.
- `processing/build_metrics.py`:
  - full/scoped run; Parquet output.
- `processing/README.md` mô tả formulas/scoped.

**Existing behavior**

- `churn_abs = sum(added+deleted)`.
- `churn_rel = churn_abs/loc_after_week_end` nếu `loc_valid` và >0; ngược lại NULL.
- `churn_count = count(rows)`.
- `n_authors = countDistinct(author_email)`.
- entropy: `n=0 → NULL`, `n=1 → 0`, `n>1 → H/log2(n)`.
- Không thay NULL bằng 0.
- `delete_ratio` chưa có.

**Unknowns**

- GAP-10..13.
- Direct CH vs Parquet output trong streaming.

## 5. Scope

- Tái sử dụng `metrics.py`/`entropy.py` (không copy công thức nếu không cần).
- Runner:
  - batch/scoped từ `file_changes`;
  - streaming micro-batch (nếu có).
- Ghi:
  - ClickHouse `file_week_metrics`, `repo_week_entropy` qua sink;
  - Parquet cho shared/Big Data (tùy runner).
- Scoped recompute theo `(repo, week_start, file_path)`.
- Quality metadata.
- Test edge cases.

## 6. Out of Scope

- Bugfix classifier.
- Risk features/training/inference.
- Kafka producer.
- DDL/sink implementation (CH-01).
- Quyết định GAP-10..13.

## 7. Input Contract

- `file_changes` sạch:
  - `repo_id`, `commit_hash`, `file_path`, `committed_at`, `week_start`, `author_email`, `added_lines`, `deleted_lines`, `loc_after`, `is_bugfix`.
- Đã dedupe/validate theo normalized contract.
- Cấu hình scope/repo/tuần.

## 8. Output Contract

- `file_week_metrics` theo `metrics-contract.md`.
- `repo_week_entropy` theo contract.
- Parquet (nếu dùng) giữ cột nội bộ cần cho verify.
- Sink ghi theo `clickhouse-sink-contract.md`.
- Metadata: rows, null counts, `loc=0`, `loc<0`, `entropy n=0/1`.

## 9. Functional Requirements

1. Dedupe trước khi cộng.
2. Tính `churn_abs`, `churn_rel`, `churn_count`, `n_authors`, LOC cuối tuần.
3. Tính entropy `n=0/1/>1`.
4. Gắn `entropy_contrib`.
5. Scoped recompute đúng.
6. Ghi CH/Parquet idempotent.
7. Quality metadata.
8. Không lọc `churn_abs=0` khỏi `file_week`.
9. Không thay NULL bằng 0.
10. Không tự chọn `delete_ratio`/`churn_count` nếu chưa chốt.

## 10. Technical Constraints

- Dùng DataFrame API, không collect toàn bộ.
- UTC, tuần thứ Hai.
- `loc_after_week_end` theo `(committed_at, commit_hash)`.
- `repo_week_entropy` nhất quán `total_churn` với `file_week`.
- Sink scope theo `(repo, week_start)`.
- Không ghi trực tiếp SQL ad-hoc; dùng sink.
- Không tính lại toàn bộ lịch sử nếu chỉ cần tuần bị ảnh hưởng (trừ khi runner chọn full rebuild).
- Không dùng `FINAL` toàn bảng nếu không cần.

## 11. Integration Requirements

- STR-01 cung cấp `file_changes`.
- CH-01 sink/DDL.
- ML-02 đọc `file_week_metrics`/entropy.
- SYNC-01 có thể load Parquet output.
- API đọc nullable.

## 12. Error Handling and Recovery

| Tình huống | Hành vi |
|---|---|
| Dữ liệu thiếu cột | Fail rõ |
| `week_start` sai | Fail/validate |
| `loc_after` NULL/âm | Giữ; `churn_rel=NULL` |
| `total_churn=0` | `entropy_norm=NULL` |
| Sink lỗi | Retry theo ledger |
| Scoped ghi lỗi | Không để partition nửa vời |
| Trùng khóa | Fail |
| Dữ liệu cũ | Recompute scope |

## 13. GAPs and Open Decisions

> Cập nhật 2026-12-09: **GAP-11/12/13 đã chốt bởi DEC-18**.

- **GAP-10:** `delete_ratio` mẫu số — chưa chốt; output NULL nếu cần.
- **GAP-11 (RESOLVED — DEC-18):** `churn_rel` NULL khi LOC NULL/âm/0.
- **GAP-12 (RESOLVED — DEC-18):** `churn_count` = số commit duy nhất sau dedupe.
- **GAP-13 (RESOLVED — DEC-18):** tuần không churn — giữ NULL.
- **GAP-18:** late event/finalize — nếu chưa chốt, không finalize tuần.
- **GAP-09:** mapping nullable — CH-01.

Không tự chọn giá trị; ghi rõ trong Handoff.

## 14. Acceptance Criteria

- [ ] `churn_abs` đúng fixture.
- [ ] `churn_rel` NULL khi LOC=0/NULL/âm.
- [ ] `n_authors` distinct email.
- [ ] `entropy_norm` = 0 khi n=1, 1 khi churn đều, NULL khi n=0.
- [ ] `entropy_contrib` đúng.
- [ ] Scoped recompute đúng.
- [ ] Ghi CH qua sink hoặc Parquet.
- [ ] Không thay NULL bằng 0.
- [ ] Quality metadata.
- [ ] Test edge cases.
- [ ] GAP-10..13 ghi rõ.

## 15. Definition of Done

- Code + test.
- Handoff ghi:
  - runner (batch/stream),
  - output CH/Parquet,
  - scope,
  - GAP status,
  - lệnh chạy.
- Không sửa DDL/sink.

## 16. Handoff Requirements

- File thay đổi.
- Formula/edge behavior thực tế.
- Output schema.
- Test đã chạy.
- GAP còn lại.
- Cách ML-02 tiêu thụ.

## 17. Context for a Fresh Coding Session

Bạn đang nối metrics vào pipeline đích. Đọc `processing/metrics.py`, `processing/entropy.py`, `processing/build_metrics.py`, `contracts/metrics-contract.md`, `contracts/clickhouse-sink-contract.md`. Mục tiêu là tính và ghi `file_week_metrics`/`repo_week_entropy`, không làm ML. Các edge case `delete_ratio`, `churn_rel`, `churn_count`, tuần rỗng chưa chốt: giữ hành vi hiện tại/NULL và ghi rõ, không tự quyết.
