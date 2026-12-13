# ML-04 — Risk Inference and Scoring

## 1. Objective

Load artifact risk model, chấm điểm `risk_score` cho `(repo, week_start, file_path)`, và ghi `file_week_risk` qua direct sink hoặc Parquet.

## 2. Background

Thiết kế §2.5.1–§2.5.2 yêu cầu:

- Chấm điểm bằng model đã huấn luyện.
- `risk_score` 0–1; không mặc định là xác suất hiệu chuẩn.
- Ghi `risk_score` + `model_version` vào `file_week_risk`.
- Cùng percent-rank policy với training.

Hiện chưa có inference code/artifact.

## 3. Source of Truth

- `docs/Phan_tich_thiet_ke_he_thong.md` §2.3.1, §2.5.1, §2.5.2.
- `docs/giá trị cần tính.md` §16.
- `docs/ghi_chu_ky_thuat.md` §5.4.
- `contracts/model-contract.md` §5.
- `contracts/clickhouse-schema-contract.md`.
- `contracts/clickhouse-sink-contract.md`.

## 4. Current State

**Existing files**

- `storage/clickhouse/init.sql` có `file_week_risk`.
- Không có inference/scoring code.
- Không có artifact.

**Existing behavior**

- Chưa score.
- `file_week_risk` trống.

**Unknowns**

- Artifact store/version (GAP-17).
- Percent-rank inference distribution (GAP-16).
- Late event/scoring window (GAP-18).

## 5. Scope

- Load artifact + metadata.
- Chuẩn bị features từ `file_week_metrics` + lịch sử `is_bugfix`.
- Percent-rank cùng policy training.
- Predict `risk_score`.
- Ghi `file_week_risk`:
  - direct CH qua sink;
  - hoặc Parquet cho SYNC-01.
- `model_version`.
- Batch/stream runner.
- Test deterministic.

## 6. Out of Scope

- Training (ML-03).
- Dataset construction (ML-02).
- Classifier (ML-01).
- Chọn artifact store (GAP-17).

## 7. Input Contract

- Artifact ML-03.
- `file_week_metrics` tuần cần score.
- Lịch sử `is_bugfix` cho `recent_bugfix_frequency`.
- Cấu hình:
  - `model_version` (nếu ép);
  - feature version;
  - percent rank policy;
  - scope.

## 8. Output Contract

- `file_week_risk`:
  - `repo`, `week_start`, `file_path`, `risk_score`, `model_version`, `updated_at`.
- Parquet (nếu dùng) cùng schema.
- Không ghi đè model_version khác nếu chưa chốt.
- Không ghi metrics/labels.

## 9. Functional Requirements

1. Load artifact + validate feature list/version.
2. Chuẩn bị 5 features.
3. Percent-rank cùng policy training.
4. Predict.
5. Ghi `file_week_risk`.
6. `model_version` từ artifact.
7. Scope theo `(repo, week_start)`.
8. Idempotent qua sink.
9. Không score nếu thiếu feature bắt buộc; policy GAP-16.
10. Log counts/version.

## 10. Technical Constraints

- Không train lại khi inference.
- Không hard-code coefficients.
- Cùng preprocessing/percent-rank với training.
- `risk_score` 0–1.
- Không tuyên bố calibration.
- Không ghi CH trực tiếp nếu chưa dùng sink.
- Không tính lại metric đã có.

## 11. Integration Requirements

- ML-03 artifact.
- MET-01 metrics.
- CH-01 sink/DDL.
- SYNC-01 nếu ghi Parquet.
- STR-01 late events (GAP-18).

## 12. Error Handling and Recovery

| Tình huống | Hành vi |
|---|---|
| Artifact thiếu/lỗi | Fail |
| Feature thiếu | Fail/theo policy |
| Percent-rank N=1 | Theo GAP-16 |
| Model version lệch | Fail |
| Sink lỗi | Retry ledger |
| Scope ghi lỗi | Replace lại |
| Late event | Theo GAP-18 |

## 13. GAPs and Open Decisions

> Cập nhật 2026-12-09: **GAP-17 đã chốt bởi DEC-19**.

- **GAP-16:** percent-rank inference.
- **GAP-17 (RESOLVED — DEC-19):** artifact/version.
- **GAP-18:** scoring window.
- **GAP-06:** label history.
- **GAP-10..13:** feature null.

## 14. Acceptance Criteria

- [ ] Load artifact.
- [ ] 5 features đúng.
- [ ] Percent-rank cùng training.
- [ ] `risk_score` 0–1.
- [ ] `model_version` đúng.
- [ ] Ghi `file_week_risk` qua sink/Parquet.
- [ ] Idempotent.
- [ ] Không train lại.
- [ ] Test deterministic.
- [ ] GAP-16..18 ghi rõ.

## 15. Definition of Done

- Code + test.
- Handoff ghi:
  - artifact path/version,
  - feature prep,
  - output,
  - test,
  - GAP.

## 16. Handoff Requirements

- File thay đổi.
- Cách chạy inference.
- Artifact/version.
- Output schema.
- Test.
- GAP.

## 17. Context for a Fresh Coding Session

Bạn đang làm inference risk. Đọc `contracts/model-contract.md` §5, `contracts/clickhouse-schema-contract.md`, `contracts/clickhouse-sink-contract.md`, `docs/giá trị cần tính.md` §16. Load artifact ML-03, chuẩn bị 5 features, percent-rank cùng policy, predict, ghi `file_week_risk`. Không train lại, không tuyên bố calibration. GAP-16/17/18 chưa chốt: không tự chọn.


---

## 18. Handoff — ML-04 (2026-12-12)

**Outcome:** `COMPLETED` — GAP-17 (`DEC-19`), GAP-06 (`DEC-24`), GAP-16 (`DEC-27`), GAP-18 (`DEC-28`) đã chốt.

### File thay đổi

- `processing/ml/risk_inference.py` — `score_risk_dataframe`, `run_risk_inference_job` (đọc ClickHouse/Parquet với lookback `[start_week - 28d, end_week)`, dùng chung `apply_percent_rank`, skip dòng thiếu `*_pr`, tính `risk_score`, ghi `file_week_risk` qua `ClickHouseSink` mode `replace_scope` hoặc Parquet).
- `processing/ml/risk_inference_cli.py` — CLI `python -m processing.ml.risk_inference_cli`.
- `tests/processing/test_ml_risk_inference.py` (mới) — 3 tests (công thức sigmoid + skip NULL feature, idempotent `ClickHouseSink` + tương thích `tools/ch_sync --dataset risk`, thiếu artifact fail).

### Cách chạy

```powershell
# Đọc ClickHouse và ghi file_week_risk trực tiếp qua ClickHouseSink
.\processing\.venv\Scripts\python.exe -m processing.ml.risk_inference_cli --source clickhouse --model-version latest

# Đọc Parquet và xuất Parquet tương thích SYNC-01
.\processing\.venv\Scripts\python.exe -m processing.ml.risk_inference_cli --source parquet --no-clickhouse --output-parquet-root data/metrics
```

### Kiểm chứng đã chạy

- `.\processing\.venv\Scripts\python.exe -m pytest tests\processing\test_ml_risk_inference.py -q` → **3 passed** (78.33s; Spark local + `FakeClickHouseClient` + `tools.ch_sync.run_sync(dataset="risk", dry_run=True)`).

### GAP Preflight

- `GAP-17` (`DEC-19`), `GAP-06` (`DEC-24`), `GAP-16` (`DEC-27`), `GAP-18` (`DEC-28`): RESOLVED. Không tuyên bố probability calibration (Stage 3).
