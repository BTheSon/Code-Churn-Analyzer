# Contract — Model

## 1. Mục đích

Định nghĩa feature/label/artifact/output cho:

- Bugfix classifier (`ML-01`).
- Risk dataset (`ML-02`).
- Risk training (`ML-03`).
- Risk inference (`ML-04`).

## 2. Bugfix classifier

### 2.1. Input

- Commit message: `subject` + `body` từ event `commit` hoặc Parquet `commits`.
- Nhãn yếu từ từ khóa `fix`, `bug` và biến thể.

### 2.2. Pipeline

1. Chuẩn hóa: lowercase, bỏ ký tự đặc biệt, mã commit, số issue (`#123`).
2. Tokenizer.
3. StopWordsRemover.
4. HashingTF.
5. IDF.
6. Logistic Regression (Spark ML).
7. Sinh `is_bugfix`.

### 2.3. Quy tắc

- Từ khóa tạo nhãn yếu phải bị loại khỏi feature để tránh học lại luật.
- Train/validation/test chia theo thời gian, không random.
- Precision/recall/F1 trên tập gán tay ~200 commit thuộc Stage 3; task chỉ cần code + hook đánh giá.
- `is_bugfix` là proxy, không ground truth.

### 2.4. Output

- Artifact classifier + metadata:
  - `model_type`: `bugfix_logistic_tfidf`
  - `model_version`
  - `trained_at`
  - `train_window`
  - `feature_config`
  - `threshold`
- Interface suy luận: `classify(commit_message) -> bool/probability`.
- Nơi lưu artifact: **DEC-19** — filesystem `data/models/<model_type>/<model_version>/`
  (`artifact.json` + `metadata.json`); dùng interface `ModelArtifactStore`, adapter filesystem mặc định.

### 2.5. Label transport

- **DEC-24 (2026-12-12):** Không sửa DDL ClickHouse. `ML-01` xuất nhãn cấp commit ra Parquet `data/labels/commit_labels/` (partition theo `repo`, gồm `repo`, `commit_hash`, `committed_at`, `is_bugfix`, `probability`, `model_version`, `updated_at`) và cung cấp interface `BugfixClassifier`.
- `ML-02` và `ML-04` đọc `is_bugfix` theo `(repo, commit_hash)` bằng `coalesce(file_changes.is_bugfix, commit_labels.is_bugfix)`.
- `file_changes.is_bugfix` nullable cho phép sync trước khi label có.

## 3. Risk dataset

### 3.1. Grain

Một mẫu cho mỗi `(repo_id, week_start, file_path)`.

### 3.2. Features (5)

| Feature | Nguồn | Ghi chú |
|---|---|---|
| `churn_rel` | `file_week_metrics` | Có thể NULL (GAP-11) |
| `churn_count` | `file_week_metrics` | Đơn vị GAP-12 |
| `entropy_contrib` | `file_week_metrics` | Có thể NULL |
| `n_authors` | `file_week_metrics` | |
| `recent_bugfix_frequency` | Lịch sử `is_bugfix` | Cửa sổ `[W-4, W-1]` |

### 3.3. Recent bugfix frequency

```text
recent_bugfix_frequency(f,W) = COUNT(BugfixTouches(f,[W-4,W-1]))
```

- Chỉ dùng commit có `is_bugfix = 1` trong 4 tuần trước W (`[W - 28 ngày, W - 7 ngày]`).
- Không dùng tuần W hoặc tương lai.
- **DEC-25 (2026-12-12):** Đếm số commit sửa lỗi duy nhất (`COUNT(DISTINCT commit_hash)`); hỗ trợ tham số cấu hình `count_mode` (mặc định `"distinct_commits"`).
- Nếu file chưa từng có bugfix trong cửa sổ → 0.

### 3.4. Label

```text
y(f,W) = 1 nếu file bị chạm bởi ít nhất một commit is_bugfix=1 trong [W+1,W+4]
         0 nếu ngược lại
```

- Cần đủ 4 tuần tương lai (`W + 28 ngày <= max_observed_week(repo)`).
- **DEC-26 (2026-12-12):** Mẫu thiếu cửa sổ tương lai giữ trong dataset với `label_complete=false` và `label=NULL`; `ML-03` chỉ lọc `label_complete=true` để huấn luyện/đánh giá.
- Không để dữ liệu tương lai lọt vào feature.
- Chia train/validation/test theo thời gian, có buffer 4 tuần giữa các tập.

### 3.5. Percent rank

```text
percent_rank(x) = (rank(x) - 1) / (N - 1)
```

- **DEC-27 (2026-12-12):** Tính trong từng `(repo, week_start)` trên các giá trị `NOT NULL` của từng feature (tránh temporal leakage và đồng nhất giữa training và inference).
- Quy tắc: feature `NULL` → `*_pr = NULL`; `N_valid <= 1` → `0.0`; `N_valid > 1` dùng `average` rank mặc định (hỗ trợ cấu hình `"average" | "min" | "max"`).
- Dòng thiếu bất kỳ feature bắt buộc nào (`any *_pr IS NULL`) bị bỏ qua khi train (`ML-03`) và khi score (`ML-04`).

### 3.6. Output dataset

Cột tối thiểu:

```text
repo, week_start, file_path,
churn_rel, churn_count, entropy_contrib, n_authors, recent_bugfix_frequency,
label, label_complete,
churn_rel_pr, churn_count_pr, entropy_contrib_pr, n_authors_pr, recent_bugfix_frequency_pr,
feature_version, dataset_version
```

- Lưu Parquet và/hoặc bảng huấn luyện; không ghi vào 5 bảng phân tích.
- Không trộn mẫu thiếu label với mẫu đủ label nếu chưa chốt.

## 4. Risk training

### 4.1. Model

- Logistic Regression (Spark MLlib).
- Một model duy nhất; không grid search trong phạm vi đồ án.
- Class weight nghịch đảo tần suất để xử lý mất cân bằng.
- Features đã percent-rank.

### 4.2. Split

- Theo thời gian.
- Train giai đoạn trước, validation/test giai đoạn sau.
- Buffer 4 tuần giữa train và test để tránh leakage.
- Không chia random.

### 4.3. Output artifact

```json
{
  "model_type": "risk_logistic",
  "model_version": "risk-2026-12-04-001",
  "trained_at": "2026-12-04T10:00:00Z",
  "feature_version": 1,
  "features": ["churn_rel_pr", "churn_count_pr", "entropy_contrib_pr", "n_authors_pr", "recent_bugfix_frequency_pr"],
  "coefficients": {"...": 0.0},
  "intercept": 0.0,
  "train_window": ["...", "..."],
  "label_window_weeks": 4,
  "class_weight": "inverse_frequency"
}
```

- `model_version` convention: **DEC-19** — `<model_type>-<YYYYMMDD>-<NNN>`, duy nhất và
  bất biến; không ghi đè version đã tồn tại.
- Artifact store ngoài ClickHouse (`data/models/...`).
- Không lưu artifact trong `file_week_risk`.

### 4.4. Evaluation hooks

- Precision@k (k=10, 20), rank correlation, baseline `churn_abs`.
- Chỉ là hook/báo cáo; ngưỡng chất lượng thuộc Stage 3 (DEC-03).
- Không tuyên bố model tốt hơn baseline nếu chưa đo.

## 5. Risk inference

### 5.1. Input

- `file_week_metrics` tuần cần score.
- `recent_bugfix_frequency` từ lịch sử.
- Artifact + `model_version`.

### 5.2. Output

`file_week_risk`:

```text
repo, week_start, file_path, risk_score, model_version, updated_at
```

- `risk_score` 0–1; không mặc định là xác suất hiệu chuẩn.
- Cùng percent-rank policy với training (`DEC-27`).
- Không score nếu thiếu feature bắt buộc (`DEC-27`); ghi thống kê số dòng bị skip.
- **DEC-28 (2026-12-12):** Không watermark/khóa tuần; chấm điểm theo scope `(repo, week_start)` và ghi qua `ClickHouseSink` mode `replace_scope` (hoặc Parquet cho `SYNC-01`).

## 6. Không thuộc contract

- Công thức churn/entropy (xem `metrics-contract.md`).
- Cách ghi ClickHouse (xem `clickhouse-sink-contract.md`).
- API response/dashboard.
- Ngưỡng chất lượng model.

## 7. Trạng thái GAP

| GAP | Ảnh hưởng |
|---|---|
| GAP-06 | RESOLVED (DEC-24) — Parquet `data/labels/commit_labels` + coalesce |
| GAP-11/12/13 | RESOLVED (DEC-18) — Feature input/null |
| GAP-10 | RESOLVED (DEC-22); `delete_ratio` không phải feature của model |
| GAP-14 | RESOLVED (DEC-25) — `COUNT(DISTINCT commit_hash)` |
| GAP-15 | RESOLVED (DEC-26) — `label_complete=false`, `label=NULL`, lọc khi train |
| GAP-16 | RESOLVED (DEC-27) — `(repo, week_start)`, `NOT NULL`, `average`, `N<=1→0.0` |
| GAP-17 | Artifact/version — **RESOLVED (DEC-19)** |
| GAP-18 | RESOLVED toàn phần (DEC-21, DEC-23, DEC-28) |
