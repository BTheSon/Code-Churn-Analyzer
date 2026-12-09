# Task Pack — Code Churn Analyzer Data Pipeline & ML

## 1. Mục đích

Task Pack này chia công việc triển khai **data pipeline và ML** của Code Churn Analyzer thành các task độc lập, đủ context để một Coding Agent ở session mới thực hiện mà không cần đọc lịch sử hội thoại.

Task Pack **không phải** tài liệu thay thế đặc tả gốc. Khi có mâu thuẫn:

1. Chỉ thị mới nhất của người dùng.
2. Task file được giao.
3. Contract dùng chung trong `contracts/`.
4. Quyết định đã chốt trong `03-decision-log.md`.
5. Source code hiện tại (bằng chứng hiện trạng, không tự động là contract).
6. Tài liệu phân tích/thiết kế gốc.

Không tự ý sửa contract dùng chung. Nếu buộc phải thay đổi, ghi rõ trong Handoff và cập nhật contract trước khi task khác dùng.

## 2. Phạm vi

**Trong phạm vi**

- Repository acquisition và Git ingestion.
- Chuẩn hóa, làm sạch, LOC reconstruction.
- Kafka event contract và producer.
- Spark Structured Streaming ingestion.
- ClickHouse schema, sink idempotent, và tool ẩn Parquet → ClickHouse.
- Churn/Entropy metrics.
- Bugfix classifier.
- Risk dataset, training, inference.

**Ngoài phạm vi**

- Frontend, dashboard, backend API (trừ contract dữ liệu mà API có thể đọc).
- Đánh giá chất lượng model, performance test, Test Report — thuộc Stage 3.
- Thay đổi tài liệu thiết kế gốc.
- Triển khai production, push/merge/release.

## 3. Cách dùng cho Coding Agent

### 3.1. Thứ tự đọc

1. `README.md` (file này).
2. `00-project-context.md`.
3. `01-current-state-and-architecture.md`.
4. `02-gap-register.md` — xem GAP nào ảnh hưởng task.
5. `03-decision-log.md` — xem quyết định đã chốt.
6. `STATUS.md` — xem task nào đã xong, đang chờ quyết định, hay chưa bắt đầu.
7. Contract liên quan trực tiếp đến task.
8. Task file được giao.
9. Source code được task dẫn chiếu.

Không đọc toàn bộ Task Pack nếu task chỉ cần một phần. Mỗi task file có mục “Source of Truth” liệt kê tài liệu/heading cần đọc.

### 3.2. Trước khi code

- Kiểm tra `git status`; không ghi đè thay đổi của session khác.
- Đọc source hiện tại; không giả định task trước đã tạo class/function/file nào.
- Thực hiện **GAP preflight bắt buộc** ở mục 3.3 trước khi sửa code phần bị ảnh hưởng.
- Không tự chốt GAP về metric/model/idempotency/label.

### 3.3. GAP preflight (bắt buộc)

Trước khi code, phải đọc:

1. `02-gap-register.md`
2. `03-decision-log.md`
3. Mục `## 13. GAPs and Open Decisions` của task
4. Contract liên quan

Sau đó lập **GAP Impact Matrix** ngay trong Handoff hoặc file `handoffs/<TASK-ID>.md`:

| GAP | Trạng thái | Ảnh hưởng AC nào? | Blocking? | Cần quyết định gì? | Phần độc lập làm được? |
|---|---|---|---|---|---|

Phân loại:

- `AFFECTED_BLOCKING`: có thể đổi behavior, schema, dữ liệu hoặc AC bắt buộc → **dừng phần bị ảnh hưởng**.
- `AFFECTED_NON_BLOCKING`: chỉ là chi tiết implementation, contract đã đủ → được làm, ghi giả định.
- `NOT_APPLICABLE`: ghi lý do.

Với mỗi GAP `AFFECTED_BLOCKING`, phải:

1. Đề xuất 2–3 phương án.
2. Nêu trade-off, ảnh hưởng task/contract/dữ liệu, và recommendation.
3. Hỏi người dùng và chờ quyết định.
4. Không code phần bị ảnh hưởng.
5. Nếu được chốt: ghi `DEC-xx`, cập nhật GAP Register/contract, rồi mới code.

Nếu chưa có quyết định:

- Chỉ làm phần độc lập.
- Task ghi `BLOCKED` với lý do `AWAITING_USER_DECISION`, hoặc `PARTIALLY_COMPLETED` nếu đã xong phần độc lập.
- Không dùng `COMPLETED` hoặc `COMPLETED (scoped)` nếu chưa được người dùng duyệt rõ phạm vi.

Mỗi task giữ **17 mục gốc**; khi thực hiện/hoàn thành, thêm mục **18. Handoff / GAP Preflight**
(hoặc file `handoffs/<TASK-ID>.md`) theo template. Mục 18 không thay thế 17 mục gốc.

### 3.4. Sau khi code

- Cập nhật Handoff trong task file hoặc `handoffs/<TASK-ID>.md` (mẫu: `handoffs/TEMPLATE.md`).
- Ghi rõ: file thay đổi, contract đã dùng, contract thay đổi (nếu có), lệnh đã chạy, kết quả thật.
- Ghi GAP preflight: `resolved`, `awaiting decision`, `accepted as non-blocking`.
- Cập nhật `STATUS.md` nếu task đổi trạng thái.
- Không tuyên bố test/validation đã pass nếu chưa chạy.
- Không dùng hội thoại làm nguồn bàn giao.

### 3.5. Trạng thái task

Trạng thái tổng hợp nằm ở `STATUS.md`. Dùng các giá trị:

- `COMPLETED`: mọi AC đạt, check bắt buộc đã chạy, không GAP blocking.
- `PARTIALLY_COMPLETED`: xong phần độc lập, còn AC/GAP blocking.
- `BLOCKED`: không thể tiếp tục vì thiếu quyết định/contract/dependency/quyền/môi trường.
- `AWAITING_USER_DECISION`: lý do block; dùng kèm `BLOCKED` hoặc `PARTIALLY_COMPLETED`.
- `NOT_STARTED`: chưa có code/handoff.

## 4. Danh sách task

| Task | Trách nhiệm | Phụ thuộc chính | GAP blocking |
|---|---|---|---|
| `ING-01` | Repo config, clone/fetch mirror, trích xuất raw, incremental | — | — |
| `ING-02` | Chuẩn hóa + làm sạch + LOC trong ingestion | ING-01 | GAP-19, GAP-25 |
| `KFK-01` | Kafka event schema + producer hai loại event | ING-02 (contract) | — (GAP-06: label NULL) |
| `STR-01` | Spark Structured Streaming ingest → `file_changes` | KFK-01, CH-01 | — (DEC-21; GAP-06 label NULL) |
| `CH-01` | ClickHouse DDL + shared sink library + ledger/staging | — | — (GAP-23 non-blocking) |
| `SYNC-01` | Tool ẩn Parquet → ClickHouse | CH-01 | CH-01 |
| `MET-01` | Churn/Entropy metrics → sink/Parquet | STR-01, CH-01 | GAP-10, GAP-18 |
| `ML-01` | Bugfix classifier + artifact | Model contract | GAP-06 |
| `ML-02` | Risk dataset 5 features + label + percent rank | MET-01, ML-01 | GAP-06, GAP-14..16 |
| `ML-03` | Logistic Regression training + artifact | ML-02 | GAP-14..16 |
| `ML-04` | Risk inference + `file_week_risk` | ML-03, MET-01, CH-01 | GAP-16, GAP-18 |

## 5. Dependency graph

```text
ING-01 ──► ING-02 ──► KFK-01 ──► STR-01 ──► MET-01 ──► ML-02 ──► ML-03 ──► ML-04
                                      │                     ▲
                                      └──────────► ML-01 ──┘

CH-01 ──► STR-01        (ghi trực tiếp ClickHouse)
CH-01 ──► SYNC-01       (Parquet → ClickHouse)
CH-01 ──► MET-01 / ML-04
SYNC-01 ◄── Parquet có sẵn: data/cleaned, data/metrics, Big Data export
```

### 5.1. Loại dependency

- **HARD**: cần contract/artifact tồn tại để tích hợp cuối.
- **SOFT**: có thể phát triển song song bằng contract + fixture.
- **NONE**: độc lập.

| Cặp | Loại | Ghi chú |
|---|---|---|
| ING-01 → ING-02 | HARD | ING-02 cần raw/commits đầu ra thật; có thể dùng fixture |
| ING-02 → KFK-01 | SOFT | KFK-01 dùng normalized feed contract + fixture |
| KFK-01 → STR-01 | SOFT | STR-01 dùng Kafka event contract + fixture |
| CH-01 → STR-01 | SOFT | STR-01 dùng sink library; cần CH-01 hoàn thành để chạy thật |
| CH-01 → SYNC-01 | HARD | SYNC-01 gọi sink library |
| STR-01 → MET-01 | HARD | MET-01 cần `file_changes` thật hoặc fixture đúng contract |
| MET-01 → ML-02 | HARD | ML-02 cần metrics + `is_bugfix` |
| ML-01 → ML-02 | SOFT | ML-02 có thể dùng nhãn fixture nếu label transport chưa chốt |
| ML-02 → ML-03 | HARD | ML-03 cần dataset |
| ML-03 → ML-04 | SOFT | ML-04 dùng artifact contract |

### 5.2. Task có thể chạy song song

- `ING-01`, `CH-01`, `ML-01` sau khi contract nền ổn định.
- `KFK-01` sau `kafka-event-contract`; không cần ING-02 hoàn thành.
- `SYNC-01` sau `CH-01`; dùng Parquet hiện có làm fixture.
- Phần transform thuần của `MET-01` có thể làm song song với `STR-01`.

## 6. Contract dùng chung

| Contract | Nội dung | Task dùng |
|---|---|---|
| `contracts/normalized-file-change-contract.md` | Bản ghi cấp tệp đã chuẩn hóa, định danh, thời gian, LOC, NULL | ING-02, KFK-01, STR-01 |
| `contracts/normalized-commit-contract.md` | Bản ghi commit đã chuẩn hóa, message cho classifier | ING-02, KFK-01, ML-01 |
| `contracts/kafka-event-contract.md` | Topic `commits.raw`, envelope, hai event type, key, producer | KFK-01, STR-01 |
| `contracts/parquet-sync-contract.md` | Manifest, registry, source version, batch id, dataset mapping | SYNC-01, MET-01, ML-04 |
| `contracts/clickhouse-schema-contract.md` | 5 bảng, kiểu, khóa, partition, nullable, staging/ledger | CH-01, STR-01, MET-01, ML-04, SYNC-01 |
| `contracts/clickhouse-sink-contract.md` | 3 mode ghi, ledger, scope, retry, MV/`daily_activity` | CH-01, STR-01, MET-01, ML-04, SYNC-01 |
| `contracts/metrics-contract.md` | Công thức, grain, NULL, edge case | MET-01, ML-02 |
| `contracts/model-contract.md` | 5 features, label, percent rank, artifact, risk output | ML-01..ML-04 |

## 7. Trạng thái quyết định và GAP

- Quyết định đã chốt: xem `03-decision-log.md` (DEC-01..DEC-21).
- GAP blocking còn mở: `GAP-06`, `GAP-10`, `GAP-14`, `GAP-15`, `GAP-16`, `GAP-18` (chỉ còn MET-01), `GAP-19`, `GAP-25`.
- GAP đã xử lý: `GAP-01`, `GAP-02`, `GAP-03`, `GAP-04`, `GAP-05`, `GAP-07`, `GAP-08`, `GAP-09` (một phần), `GAP-11`, `GAP-12`, `GAP-13`, `GAP-17`, `GAP-20`, `GAP-21`, `GAP-22`, `GAP-23` (accepted non-blocking).

Khi GAP blocking ảnh hưởng task:

1. Không tự chọn giá trị.
2. Làm phần độc lập.
3. Ghi rõ trong Handoff.
4. Đề xuất phương án, nhưng không triển khai phần chưa chốt.

## 8. Quy tắc cập nhật contract

- Contract là nguồn tham chiếu ổn định; không sửa để “cho khớp code” mà không ghi nhận.
- Thay đổi contract phải:
  1. Nêu lý do và phạm vi ảnh hưởng.
  2. Ghi ngày, task gây thay đổi, mức độ (compatible/breaking).
  3. Cập nhật mọi task/contract liên quan trong cùng thay đổi.
  4. Không hạ cấp một GAP đang mở thành “đã chốt” nếu chưa có quyết định.
- Nếu implementation buộc phải khác contract, dừng phần bị ảnh hưởng và báo.

## 9. Quy tắc bàn giao

Mỗi task hoàn thành phải để lại:

- File/code thay đổi.
- Interface thực tế (hàm, CLI, schema, config key).
- Lệnh chạy và exit code.
- Contract đã dùng; contract đã thay đổi (nếu có).
- Test/check đã chạy và kết quả thật.
- GAP còn lại.
- Việc cần làm tiếp.

Không dùng “task trước đã xong” làm bằng chứng. Session sau chỉ tin repository + contract + Handoff đã ghi.

## 10. Kiểm tra tính độc lập của một task

Một task đạt yêu cầu khi trả lời được:

1. Chỉ đọc task + contract dẫn chiếu có hiểu mục tiêu?
2. Biết chính xác input/output?
3. Biết phạm vi được sửa?
4. Không cần hỏi session trước đã code gì?
5. Nếu upstream chưa có, có thể dùng contract/fixture?
6. Nếu source khác tài liệu, biết cách báo conflict?
7. Có thể bàn giao mà không cần chuyển hội thoại?

Nếu câu trả lời là “không”, task phải bổ sung context hoặc thu hẹp ranh giới.

## 11. Trạng thái Task Pack

- Phiên bản: 1.1
- Ngày tạo: 2026-12-04
- Cập nhật: 2026-12-09 (chốt DEC-17..21: envelope Kafka, metric edge semantics, model artifact store, `daily_activity` state, late-event STR-01).
- Trạng thái: sẵn sàng dùng cho các session triển khai.
- Trạng thái task: xem `STATUS.md`.
- Source code đã bắt đầu được triển khai bởi các task (xem `STATUS.md`); Task Pack không tự thay đổi source.
