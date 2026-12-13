# ML-01 — Bugfix Classifier

## 1. Objective

Xây dựng pipeline NLP/ML nhận diện commit sửa lỗi (`is_bugfix`) từ commit message, tạo artifact và interface suy luận cho pipeline.

## 2. Background

Thiết kế §1.2.4, §2.3.1 và `giá trị cần tính.md` §11 yêu cầu:

- Chuẩn hóa commit message.
- Tokenizer.
- StopWordsRemover.
- HashingTF.
- IDF.
- Logistic Regression (Spark ML).
- Nhãn yếu từ `fix`/`bug`; loại từ khóa khỏi feature.
- Kiểm chứng thủ công ~200 commit (Stage 3).

Hiện chưa có code. Parser `commits` có `subject`/`body`; `file_changes` không có message.

## 3. Source of Truth

- `docs/Phan_tich_thiet_ke_he_thong.md` §1.2.4, §2.3.1, §2.4.1, §2.5.2.
- `docs/giá trị cần tính.md` §11.
- `docs/bigdatathuyết minh.docx.md` §III.2.
- `docs/ghi_chu_ky_thuat.md` §5.3.
- `contracts/model-contract.md` §2.
- `contracts/kafka-event-contract.md` (commit event).

## 4. Current State

**Existing files**

- `ingestion/scripts/parser/src/schema.rs` (commits subject/body).
- `docs/giá trị cần tính.md` §11.
- Không có code ML.

**Existing behavior**

- `is_bugfix` luôn NULL trong Parquet.
- Không có classifier/artifact.
- Không có nơi lưu label (GAP-06).

**Unknowns**

- Label transport/storage.
- Tập gán tay 200 commit.
- Ngưỡng quyết định `is_bugfix`.
- Artifact store (GAP-17).

## 5. Scope

- Spark ML pipeline:
  - normalize message;
  - Tokenizer;
  - StopWordsRemover;
  - HashingTF;
  - IDF;
  - LogisticRegression.
- Weak label generation từ từ khóa.
- Loại từ khóa khỏi feature.
- Train/validation/test theo thời gian.
- Artifact + metadata.
- Interface `classify(commit_message)`.
- Inference runner:
  - đọc commit events/Parquet commits;
  - sinh label/probability;
  - xuất theo contract label (khi GAP-06 chốt).
- Evaluation hook precision/recall/F1 (không đặt ngưỡng Stage 3).

## 6. Out of Scope

- Risk model.
- ClickHouse schema/writer.
- Chọn label transport (GAP-06).
- Gán nhãn thủ công 200 commit (Stage 3).
- API.

## 7. Input Contract

- Commit messages:
  - `commit_hash`, `repo_id`, `committed_at`, `subject`, `body`.
- Từ event `commit` hoặc Parquet `commits`.
- Cấu hình:
  - `weak_label_keywords`;
  - `exclude_keywords_from_features`;
  - `hash_dimension`;
  - `threshold`;
  - train window.

## 8. Output Contract

- Artifact classifier + metadata theo `model-contract.md` §2.4.
- Label output:
  - `commit_hash`, `repo_id`, `is_bugfix`, `probability`, `model_version`.
- Transport/storage:
  - **chưa chốt** GAP-06;
  - cung cấp interface để sau này gắn compacted topic/bảng CH/stream join.
- Không ghi trực tiếp `file_changes` nếu chưa có quyết định.

## 9. Functional Requirements

1. Chuẩn hóa message: lowercase, bỏ ký tự đặc biệt, mã commit, `#123`.
2. Tokenize; bỏ stopwords.
3. TF-IDF.
4. Logistic Regression.
5. Nhãn yếu từ keyword.
6. Loại keyword khỏi feature.
7. Chia tập theo thời gian.
8. Train + predict probability.
9. Threshold → bool.
10. Lưu artifact/metadata.
11. Inference batch/stream.
12. Log version/threshold.
13. Không dùng dữ liệu tương lai.

## 10. Technical Constraints

- Spark MLlib.
- Không random split.
- Không dùng label keyword làm feature.
- Không tuyên bố chất lượng nếu chưa đánh giá.
- Artifact ngoài ClickHouse.
- Deterministic với seed cấu hình.
- Không log message đầy đủ nếu có dữ liệu nhạy cảm.
- Không phụ thuộc `processing` nếu tạo package ML riêng; có thể dùng `processing.spark`.

## 11. Integration Requirements

- Commit events từ KFK-01.
- STR-01 cần label interface nếu transport chốt.
- ML-02 cần `is_bugfix` lịch sử/label.
- `file_changes.is_bugfix` nullable.
- Không chặn SYNC-01.

## 12. Error Handling and Recovery

| Tình huống | Hành vi |
|---|---|
| Message rỗng | Nhãn 0/probability thấp; log |
| Thiếu label | Bỏ khỏi train |
| Mất cân bằng | Class weight |
| Artifact lỗi | Fail rõ |
| Inference thiếu model | Fail, không default |
| Schema message đổi | Fail/version |
| Train window rỗng | Fail |

## 13. GAPs and Open Decisions

> Cập nhật 2026-12-09: **GAP-17 đã chốt bởi DEC-19**.

- **GAP-06 (BLOCKING):** label transport.
- **GAP-17 (RESOLVED — DEC-19):** filesystem `data/models/...` + metadata JSON.
- **GAP-05:** commit event schema.
- **GAP-19:** message normalization phụ thuộc raw text; không xử lý path.

## 14. Acceptance Criteria

- [ ] Pipeline train chạy trên fixture.
- [ ] Weak label + keyword exclusion.
- [ ] TF-IDF + LR.
- [ ] Temporal split.
- [ ] Artifact + metadata.
- [ ] Inference interface.
- [ ] Không leakage.
- [ ] Evaluation hook (precision/recall/F1).
- [ ] Không ghi CH trực tiếp nếu transport chưa chốt.
- [ ] GAP-06/17 ghi rõ.

## 15. Definition of Done

- Code + test.
- Artifact fixture (nếu được phép tạo trong `data/`).
- Handoff ghi:
  - pipeline,
  - artifact format,
  - threshold,
  - label transport status,
  - test.
- Không tuyên bố chất lượng model.

## 16. Handoff Requirements

- File thay đổi.
- Artifact/metadata.
- Interface inference.
- Cách chạy train/infer.
- Test.
- GAP.

## 17. Context for a Fresh Coding Session

Bạn đang xây classifier `is_bugfix` bằng Spark MLlib. Đọc `contracts/model-contract.md` §2, `docs/giá trị cần tính.md` §11, `docs/ghi_chu_ky_thuat.md` §5.3, và schema `commits` trong parser. Dùng subject/body; nhãn yếu từ keyword; loại keyword khỏi feature; chia theo thời gian. Chưa chốt nơi lưu label (GAP-06) và artifact (GAP-17): cung cấp interface, không tự chọn transport/ghi CH.


---

## 18. Handoff — ML-01 (2026-12-12)

**Outcome:** `COMPLETED` — GAP-17 đã chốt ở `DEC-19` và GAP-06 đã chốt ở `DEC-24`.

### File thay đổi

- `processing/ml/__init__.py` — export API `processing.ml`.
- `processing/ml/artifact_store.py` — `ModelArtifactStore`, `FilesystemModelArtifactStore` theo `DEC-19` (`artifact.json` + `metadata.json` + `artifact_sha256`, version bất biến).
- `processing/ml/bugfix_classifier.py` — `normalize_commit_message_col`, `train_bugfix_classifier` (weak label + loại keyword khỏi feature + temporal split + class weight + HashingTF/IDF/LR), `BugfixClassifier` (`classify`, `classify_dataframe`), `evaluate_bugfix_predictions`, `write_commit_labels_parquet`.
- `processing/ml/bugfix_cli.py` — CLI `python -m processing.ml.bugfix_cli train|infer`.
- `tests/processing/test_ml_artifact_store.py` (mới) — 3 tests.
- `tests/processing/test_ml_bugfix.py` (mới) — 4 tests.

### Interface & Cách chạy

```powershell
# Huấn luyện
.\processing\.venv\Scripts\python.exe -m processing.ml.bugfix_cli train --input-root data/cleaned/commits --models-root data/models

# Suy luận xuất nhãn ra data/labels/commit_labels (DEC-24)
.\processing\.venv\Scripts\python.exe -m processing.ml.bugfix_cli infer --input-root data/cleaned/commits --models-root data/models --output-root data/labels/commit_labels
```

### Kiểm chứng đã chạy

- `.\processing\.venv\Scripts\python.exe -m pytest tests\processing\test_ml_artifact_store.py tests\processing\test_ml_bugfix.py -q` → **7 passed** (148.55s).

### GAP Preflight

- `GAP-17`: RESOLVED (`DEC-19`).
- `GAP-06`: RESOLVED (`DEC-24` — xuất Parquet `data/labels/commit_labels`, không sửa DDL ClickHouse).
- Đánh giá ~200 commit gán tay: thuộc Stage 3 (`DEC-03`), không thuộc phạm vi task này.
