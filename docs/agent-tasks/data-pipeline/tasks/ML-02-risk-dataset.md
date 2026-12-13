# ML-02 — Risk Dataset and Features

## 1. Objective

Xây dựng dataset huấn luyện cho risk model gồm 5 đặc trưng, nhãn mục tiêu 4 tuần tương lai, và percent-rank theo repository.

## 2. Background

Thiết kế §2.5.2 và `giá trị cần tính.md` §12–14 yêu cầu:

- 5 features: `churn_rel`, `churn_count`, `entropy_contrib`, `n_authors`, `recent_bugfix_frequency`.
- `recent_bugfix_frequency` trong `[W-4, W-1]`.
- Label `y=1` nếu file bị chạm bởi commit `is_bugfix=1` trong `[W+1, W+4]`.
- Percent-rank trong từng repo.
- Chia thời gian, tránh leakage.

Hiện chưa có code; metrics đã có, label classifier/transport chưa chốt.

## 3. Source of Truth

- `docs/Phan_tich_thiet_ke_he_thong.md` §2.5.2.
- `docs/giá trị cần tính.md` §12, §13, §14.
- `docs/bigdatathuyết minh.docx.md` §II, §III.2.
- `docs/ghi_chu_ky_thuat.md` §5.3, §5.4.
- `contracts/model-contract.md` §3.
- `contracts/metrics-contract.md`.

## 4. Current State

**Existing files**

- `processing/metrics.py`, `entropy.py`.
- `storage/clickhouse/init.sql`.
- Không có dataset/feature code.

**Existing behavior**

- Metrics có `file_week`/entropy.
- `is_bugfix` có thể NULL.
- Chưa có label dataset.

**Unknowns**

- `recent_bugfix_frequency` count (GAP-14).
- Label completeness (GAP-15).
- Percent-rank tie/small N (GAP-16).
- Label transport (GAP-06).

## 5. Scope

- Đọc `file_week_metrics` + `repo_week_entropy` + lịch sử `is_bugfix`.
- Tính 5 features.
- Tính `recent_bugfix_frequency` window `[W-4,W-1]`.
- Tính label `[W+1,W+4]`; đánh dấu `label_complete`.
- Percent-rank theo repo/feature.
- Temporal split metadata.
- Xuất Parquet/table huấn luyện.
- Test fixture nhỏ.

## 6. Out of Scope

- Train model (ML-03).
- Classifier training (ML-01).
- ClickHouse DDL/sink.
- API.

## 7. Input Contract

- `file_week_metrics`/`file_week`:
  - `repo`, `week_start`, `file_path`, `churn_rel`, `churn_count`, `entropy_contrib`, `n_authors`.
- `file_changes`/labels:
  - `repo`, `commit_hash`, `file_path`, `week_start`, `is_bugfix`.
- Cấu hình:
  - `feature_window` (4 tuần);
  - `label_window` (4 tuần);
  - `percent_rank_policy`;
  - split windows.

## 8. Output Contract

Dataset theo `model-contract.md` §3.6:

```text
repo, week_start, file_path,
churn_rel, churn_count, entropy_contrib, n_authors, recent_bugfix_frequency,
label, label_complete,
churn_rel_pr, churn_count_pr, entropy_contrib_pr, n_authors_pr, recent_bugfix_frequency_pr,
feature_version, dataset_version
```

- Parquet/table trung gian; không ghi 5 bảng phân tích.
- Metadata: rows, positive rate, incomplete labels, split.

## 9. Functional Requirements

1. Chọn mẫu `(repo, week_start, file_path)`.
2. Join metrics.
3. Tính `recent_bugfix_frequency` từ lịch sử, không dùng W/future.
4. Tính label từ `[W+1,W+4]`.
5. Đánh dấu `label_complete`.
6. Percent-rank trong repo/feature.
7. Chia temporal train/validation/test + buffer.
8. Xuất dataset + metadata.
9. Không leakage.
10. Không tự chọn tie/count nếu chưa chốt.

## 10. Technical Constraints

- Spark DataFrame; không collect.
- UTC, tuần thứ Hai.
- Feature chỉ từ `<= W` (thực tế `[W-4,W-1]` cho recent bugfix).
- Label chỉ từ `[W+1,W+4]`.
- Percent-rank tính riêng repo.
- Không dùng label keyword làm feature.
- Không trộn train/test.
- Không ghi CH trực tiếp.

## 11. Integration Requirements

- MET-01 output.
- ML-01 labels (GAP-06).
- ML-03 đọc dataset.
- ML-04 dùng cùng percent-rank policy.
- STR-01 `file_changes`.

## 12. Error Handling and Recovery

| Tình huống | Hành vi |
|---|---|
| Thiếu metrics | Fail/ghi rõ |
| Thiếu label | `label_complete=false`; theo GAP-15 |
| `is_bugfix` NULL | Không tính là bugfix; log |
| Repo ít mẫu | Theo GAP-16 |
| Split rỗng | Fail |
| Feature NULL | Theo contract; không thay 0 |
| Leakage window | Fail test |

## 13. GAPs and Open Decisions

> Cập nhật 2026-12-09: **GAP-11/12 đã chốt bởi DEC-18** (input feature NULL/count).

- **GAP-14:** count recent bugfix.
- **GAP-15:** incomplete label.
- **GAP-16:** percent-rank tie/small N.
- **GAP-06:** label transport.
- **GAP-10..13:** feature null.
- **GAP-18:** late event/finalize.

## 14. Acceptance Criteria

- [ ] 5 features đúng grain.
- [ ] `recent_bugfix_frequency` chỉ dùng `[W-4,W-1]`.
- [ ] Label chỉ dùng `[W+1,W+4]`.
- [ ] `label_complete` đúng.
- [ ] Percent-rank theo repo, có test.
- [ ] Temporal split + buffer.
- [ ] Không leakage.
- [ ] Dataset schema đúng contract.
- [ ] Metadata positive rate/incomplete.
- [ ] GAP-14..16 ghi rõ.

## 15. Definition of Done

- Code + test.
- Dataset fixture/metadata.
- Handoff ghi:
  - feature/label windows,
  - percent-rank policy,
  - split,
  - GAP,
  - cách ML-03 đọc.
- Không train model.

## 16. Handoff Requirements

- File thay đổi.
- Dataset schema + sample.
- Feature/label logic.
- Percent-rank policy.
- Test.
- GAP.

## 17. Context for a Fresh Coding Session

Bạn đang tạo dataset risk. Đọc `contracts/model-contract.md` §3, `contracts/metrics-contract.md`, `docs/giá trị cần tính.md` §12–14. Dùng metrics + `is_bugfix`; feature window `[W-4,W-1]`, label `[W+1,W+4]`, percent-rank theo repo, split theo thời gian. Các GAP-14/15/16 chưa chốt: cung cấp policy cấu hình, không tự chọn; ghi rõ.


---

## 18. Handoff — ML-02 (2026-12-12)

**Outcome:** `COMPLETED` — các GAP-06, GAP-14, GAP-15, GAP-16 đã chốt ở `DEC-24..DEC-27`.

### File thay đổi

- `processing/ml/percent_rank.py` — `RISK_FEATURES`, `RISK_FEATURE_PR_COLUMNS`, `apply_percent_rank` theo `(repo, week_start)` trên giá trị `NOT NULL` (`DEC-27`).
- `processing/ml/risk_dataset.py` — `resolve_effective_bugfix` (`DEC-24`), `compute_recent_bugfix_frequency` (`DEC-25`), `attach_future_bugfix_labels` (`DEC-26`), `assign_temporal_split` (buffer 4 tuần), `build_risk_dataset_dataframe`, `run_risk_dataset_job`.
- `processing/ml/risk_dataset_cli.py` — CLI `python -m processing.ml.risk_dataset_cli`.
- `tests/processing/test_ml_percent_rank.py` (mới) — 1 test (`average`/`min`/`max`, `N=1`, `NULL`, cô lập repo/tuần).
- `tests/processing/test_ml_risk_dataset.py` (mới) — 2 tests (cửa sổ `[W-4, W-1]`/`[W+1, W+4]`, `label_complete`, buffer violation).

### CLI & Cách ML-03 đọc

```powershell
.\processing\.venv\Scripts\python.exe -m processing.ml.risk_dataset_cli --source parquet --dataset-version risk_ds_v1
```

- Output Parquet tại `data/ml_datasets/risk/<dataset_version>/` (partition theo `repo`), kèm `_metadata.json`.
- `ML-03` đọc Parquet trên, lọc `label_complete == True` và không có `NULL` ở 5 cột `*_pr`, tách theo cột `split` (`train` / `validation` / `test`).

### Kiểm chứng đã chạy

- `.\processing\.venv\Scripts\python.exe -m pytest tests\processing\test_ml_percent_rank.py tests\processing\test_ml_risk_dataset.py -q` → **3 passed** (40.90s).

### GAP Preflight

- `GAP-06` (`DEC-24`), `GAP-14` (`DEC-25`), `GAP-15` (`DEC-26`), `GAP-16` (`DEC-27`): RESOLVED.
