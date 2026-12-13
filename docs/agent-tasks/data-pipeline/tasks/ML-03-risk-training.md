# ML-03 — Risk Model Training

## 1. Objective

Huấn luyện Logistic Regression (Spark MLlib) trên risk dataset, tạo artifact + metadata để ML-04 suy luận.

## 2. Background

Thiết kế §1.2.4, §2.5.2 yêu cầu:

- Logistic Regression.
- 5 features đã percent-rank.
- Class weight nghịch đảo tần suất.
- Chia thời gian, buffer chống leakage.
- So sánh baseline `churn_abs` ở Stage 3.

Hiện chưa có training code/artifact.

## 3. Source of Truth

- `docs/Phan_tich_thiet_ke_he_thong.md` §1.2.4, §2.5.2, §4.1.
- `docs/giá trị cần tính.md` §15, §16, §17, §18.
- `docs/ghi_chu_ky_thuat.md` §5.4.
- `contracts/model-contract.md` §4.
- `contracts/metrics-contract.md` (baseline).

## 4. Current State

**Existing files**

- Không có `processing/ml/*`.
- Không có artifact.
- `file_week_risk` DDL có `model_version`.

**Existing behavior**

- Chưa train/score.
- Chưa có percent-rank dataset.

**Unknowns**

- Artifact store/version (GAP-17).
- Percent-rank policy (GAP-16).
- Label completeness (GAP-15).

## 5. Scope

- Đọc dataset ML-02.
- Train Logistic Regression.
- Class weight.
- Temporal train/validation/test.
- Lưu artifact + metadata.
- Evaluation hook precision@k/rank correlation/baseline.
- Test reproducibility.
- CLI.

## 6. Out of Scope

- Dataset construction (ML-02).
- Inference/score (ML-04).
- ClickHouse writer.
- Chọn artifact store cuối cùng (GAP-17).
- Đặt ngưỡng chất lượng.

## 7. Input Contract

- Dataset ML-02:
  - features percent-rank;
  - `label`, `label_complete`;
  - split/window metadata.
- Cấu hình:
  - `max_iter`, `reg_param`, `elastic_net_param`;
  - class weight;
  - seed;
  - artifact store.

## 8. Output Contract

- Artifact theo `model-contract.md` §4.3:
  - coefficients/intercept;
  - feature list/version;
  - model_version;
  - train window;
  - threshold nếu có.
- Metadata JSON.
- Evaluation report (không phải điều kiện pass Stage 3).
- Không ghi `file_week_risk`.

## 9. Functional Requirements

1. Validate dataset/schema.
2. Chọn train/validation/test theo thời gian.
3. Fit LR với class weight.
4. Lưu artifact/metadata.
5. Sinh `model_version`.
6. Evaluation hook:
   - precision@10/20;
   - rank correlation;
   - baseline `churn_abs`.
7. Log metrics.
8. Không leakage.
9. Reproducible với seed.
10. Không tuyên bố chất lượng nếu chưa đo.

## 10. Technical Constraints

- Spark MLlib.
- Không random split.
- Không dùng test để chọn model.
- Không lưu artifact trong ClickHouse.
- Không hard-code hệ số.
- Không thay feature/threshold của inference nếu không cập nhật contract.
- `model_version` unique/immutable.

## 11. Integration Requirements

- ML-02 dataset.
- ML-04 artifact contract.
- CH-01 `file_week_risk` schema.
- Stage 3 dùng evaluation hook.

## 12. Error Handling and Recovery

| Tình huống | Hành vi |
|---|---|
| Dataset thiếu cột | Fail |
| Train rỗng | Fail |
| Test rỗng | Fail |
| Mất cân bằng | Class weight |
| Artifact ghi lỗi | Fail, không publish metadata |
| Model không hội tụ | Cảnh báo, ghi config |
| Version trùng | Fail/không ghi đè |

## 13. GAPs and Open Decisions

> Cập nhật 2026-12-09: **GAP-17 đã chốt bởi DEC-19**.

- **GAP-17 (RESOLVED — DEC-19):** filesystem `data/models/...` + metadata JSON.
- **GAP-16:** percent-rank policy.
- **GAP-15:** label completeness.
- **GAP-14:** recent bugfix count.
- **GAP-18:** scoring window.

## 14. Acceptance Criteria

- [ ] Train LR từ dataset.
- [ ] Class weight.
- [ ] Temporal split + buffer.
- [ ] Artifact + metadata.
- [ ] `model_version`.
- [ ] Evaluation hook.
- [ ] Reproducible.
- [ ] Không leakage.
- [ ] Không ghi CH.
- [ ] GAP-17 ghi rõ.

## 15. Definition of Done

- Code + test.
- Artifact fixture (nếu được phép).
- Handoff ghi:
  - config,
  - artifact format/store,
  - model_version,
  - evaluation hook,
  - test.
- Không tuyên bố precision@k đạt ngưỡng.

## 16. Handoff Requirements

- File thay đổi.
- Artifact/metadata.
- Cách train.
- Evaluation output.
- Test.
- GAP.

## 17. Context for a Fresh Coding Session

Bạn đang train risk model. Đọc `contracts/model-contract.md` §4, `docs/giá trị cần tính.md` §15–18, `docs/ghi_chu_ky_thuat.md` §5.4. Dùng dataset ML-02, LR MLlib, class weight, split theo thời gian. Lưu artifact ngoài ClickHouse; `model_version` do bạn sinh nhưng phải theo contract. Không đánh giá chất lượng/không tuyên bố pass Stage 3; chỉ cung cấp hook.


---

## 18. Handoff — ML-03 (2026-12-12)

**Outcome:** `COMPLETED` — GAP-17 (`DEC-19`), GAP-15 (`DEC-26`), GAP-16 (`DEC-27`) đã chốt.

### File thay đổi

- `processing/ml/risk_trainer.py` — `train_risk_model`, `evaluate_risk_predictions`, `precision_at_k`, `spearman_rank_correlation`.
- `processing/ml/risk_trainer_cli.py` — CLI `python -m processing.ml.risk_trainer_cli`.
- `tests/processing/test_ml_risk_training.py` (mới) — 3 tests (reproducibility, evaluation hooks + baseline `churn_abs`, temporal leakage & schema validation).

### Cách chạy

```powershell
.\processing\.venv\Scripts\python.exe -m processing.ml.risk_trainer_cli --dataset-path data/ml_datasets/risk/risk_ds_v1 --models-root data/models
```

### Kiểm chứng đã chạy

- `.\processing\.venv\Scripts\python.exe -m pytest tests\processing\test_ml_risk_training.py -q` → **3 passed** (67.01s).

### GAP Preflight

- `GAP-17` (`DEC-19`), `GAP-15` (`DEC-26`), `GAP-16` (`DEC-27`): RESOLVED. Đánh giá chất lượng model thuộc Stage 3 (`DEC-03`).
