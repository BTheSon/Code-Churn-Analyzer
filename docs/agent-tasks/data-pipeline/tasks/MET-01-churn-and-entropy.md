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
> Cập nhật 2026-12-11: **GAP-10 chốt bởi DEC-22**, **GAP-18 (phần MET-01) chốt bởi DEC-23**.
> Các ghi chú "chưa chốt" bên dưới là lịch sử trước quyết định.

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


## 18. Handoff — MET-01 (2026-12-11)

**Outcome:** `COMPLETED` — GAP-10 và GAP-18 đã được người dùng chốt bằng **DEC-22** và
**DEC-23**; runner batch/scoped tính metrics + entropy và ghi ClickHouse qua sink CH-01 đã
xong, test edge case pass.

### GAP preflight (DEC-16)

| GAP | Trạng thái | Ảnh hưởng AC | Blocking? | Cần quyết định | Phần độc lập |
|---|---|---|---|---|---|
| GAP-10 | RESOLVED (DEC-22) | `delete_ratio` | Không | — | `sum(deleted)/churn_abs`, NULL khi `churn_abs=0` |
| GAP-18 | RESOLVED cho MET-01 (DEC-23) | late event / finalize | Không | — | Không watermark; recompute scoped |
| GAP-11 | RESOLVED (DEC-18) | `churn_rel` khi LOC NULL/0/âm | Không | — | Giữ `NULL` |
| GAP-12 | RESOLVED (DEC-18) | `churn_count` | Không | — | Số commit duy nhất sau dedupe |
| GAP-13 | RESOLVED (DEC-18) | Tuần không churn | Không | — | `n_files=0`, `entropy_norm=NULL` |
| GAP-09 | RESOLVED (DEC-11/12) | Mapping nullable sang CH | Không | — | Dùng `ClickHouseSink` |

Không còn GAP `AFFECTED_BLOCKING`.

### File thay đổi

- `processing/metrics.py`:
  - thêm `attach_delete_ratio(file_week, file_changes)` — DEC-22.
  - thêm `collect_delete_ratio_quality(df)` — đếm NULL, validate miền `[0,1]`.
- `processing/metrics_job/` (mới):
  - `__init__.py` — export config/result/runner.
  - `runner.py` — đọc `file_changes FINAL` từ ClickHouse hoặc `data/cleaned` Parquet;
    tái sử dụng `deduplicate_file_changes`, `validate_file_changes`, `build_file_week`,
    `assert_unique_file_week`, `compute_entropy`, `attach_entropy_contrib`,
    `attach_delete_ratio`, `validate_entropy`, `collect_file_week_quality`,
    `collect_delete_ratio_quality`; ghi `file_week_metrics`/`repo_week_entropy` qua
    `ClickHouseSink` (`mode="replace_scope"`, scope `(repo, week_start)`);
    xuất quality JSON/Parquet tùy chọn.
  - `cli.py`, `__main__.py` — CLI `python -m processing.metrics_job`.
- `tests/processing/test_metrics_job.py` (mới) — 5 test Spark + fake ClickHouse.
- `tests/processing/test_metrics.py` — thêm test `attach_delete_ratio`/quality.
- `processing/README.md` — §6.15 runner MET-01; cập nhật ghi chú GAP-18.
- Task Pack: `03-decision-log.md` (DEC-22/23), `02-gap-register.md`,
  `contracts/metrics-contract.md`, `README.md`, `STATUS.md`.

### CLI

```powershell
# Đọc ClickHouse file_changes FINAL, tính scoped và ghi lại ClickHouse
.\processing\.venv\Scripts\python.exe -m processing.metrics_job `
  --repo sqlite_sqlite --start-week 2026-01-05 --end-week 2026-01-26 `
  --source-version 2026-12-11T00:00:00Z

# Đọc Parquet, không ghi ClickHouse, xuất Parquet + quality JSON
.\processing\.venv\Scripts\python.exe -m processing.metrics_job `
  --source parquet --repo sqlite_sqlite --no-clickhouse `
  --output-parquet-root data/metrics `
  --metadata-path data/metrics/_meta/met01.json
```

- Exit: `0` thành công; `1` lỗi dữ liệu/validation/ClickHouse; `2` CLI sai.
- Direct writer dùng `source="spark_stream"` vì `clickhouse-sink-contract` chỉ cho
  `spark_stream`/`parquet_sync`.

### Ngữ nghĩa thực tế

- `delete_ratio = sum(deleted_lines) / churn_abs` trên grain file-week, tính từ
  `file_changes` đã dedupe; `NULL` khi `churn_abs=0`; miền `[0,1]` (DEC-22).
- Không thêm cột tổng `deleted_lines` vào `file_week_metrics`/Parquet contract.
- Không watermark, không finalize tuần; recompute theo scope `(repo, week_start)`
  bằng `replace_scope` (DEC-23). Late event vào ở lần recompute kế tiếp.
- Dedupe trước khi cộng; `churn_count`/`n_authors` theo DEC-18.
- Entropy chỉ xét `churn_abs>0`; `n=0` → NULL, `n=1` → 0, `n>1` → `H/log2(n)`.
- Quality metadata: `loc_null/negative/zero`, `churn_rel_null`,
  `delete_ratio_null/min/max`, `entropy.zero_file_weeks/single_file_weeks`.

### Kiểm chứng đã chạy

- `pytest tests\processing\test_metrics.py tests\processing\test_metrics_job.py -q`
  → **11 passed** (630.3s; Spark local + fake ClickHouse).
  - Edge cases: `n=0/1/2`, `loc=0/âm/NULL`, dedupe, `delete_ratio` (3/18, 4/4, 0/3, NULL
    khi churn 0), `entropy_contrib=NULL`, `replace_scope` + ledger, quality JSON.
  - Idempotent rerun cùng `source_version` → skip 2 bảng; input rỗng → 0 dòng;
    input âm → `MetricsValidationError`; CLI tuần không phải thứ Hai → exit 2.
- `python -m processing.metrics_job --help` → exit 0.
- `python -m compileall -q processing/metrics.py processing/metrics_job tests/processing/test_metrics.py tests/processing/test_metrics_job.py` → OK.

### Chưa chạy

- Integration ClickHouse thật (Docker daemon không chạy).
- Chưa chạy MET-01 trên toàn bộ repo/dữ liệu lớn (chỉ unit test + fake client).

### GAP / rủi ro còn lại

- Không còn GAP blocking cho MET-01.
- Parquet `data/metrics/file_week` hiện có (legacy `build_metrics`) chưa có cột
  `delete_ratio`; SYNC-01 sẽ ghi NULL cho cột optional này đến khi Parquet được tạo lại
  bằng runner MET-01 (hoặc cập nhật `build_metrics.py`).
- `is_bugfix` vẫn NULL từ STR-01; ML-02 cần GAP-06/GAP-14..16 trước khi hoàn tất dataset.
- Không tuyên bố exactly-once; sink bảo đảm idempotent theo ledger/scope.

### Handoff cho ML-02

- Đọc `file_week_metrics` và `repo_week_entropy`; `delete_ratio` đã có giá trị.
- Cần `is_bugfix` lịch sử → chờ quyết định GAP-06; các GAP-14..16 vẫn mở.
