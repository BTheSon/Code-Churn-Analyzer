# SYNC-01 — Hidden Parquet → ClickHouse Sync

## 1. Objective

Xây dựng tool ẩn `tools/ch_sync` để đồng bộ Parquet có sẵn hoặc mới tạo vào ClickHouse cho PTTK dùng, mà không tính lại metric và không thay thế direct Spark writer.

## 2. Background

Hai dự án dùng chung dữ liệu tính toán nhưng khác storage:

- PTTK dùng ClickHouse.
- Big Data dùng Parquet.

`tools/ch_sync` là cầu nối vận hành:

- Bootstrap ClickHouse từ `data/cleaned`/`data/metrics` hiện có.
- Backfill một repo/khoảng tuần.
- Đồng bộ Parquet do Big Data hoặc job mới tạo.
- Không tính churn/entropy/risk; chỉ map + load.

Tool dùng `storage.clickhouse.sink` (CH-01) để idempotency.

## 3. Source of Truth

- `docs/ghi_chu_ky_thuat.md` §1.3 (worker độc lập), §1.4 (Parquet không phải storage PTTK), §5.2.
- `docs/Phan_tich_thiet_ke_he_thong.md` §2.3.3, §2.4.2.
- `contracts/parquet-sync-contract.md`.
- `contracts/clickhouse-schema-contract.md`.
- `contracts/clickhouse-sink-contract.md`.
- `03-decision-log.md` DEC-09..DEC-14.

## 4. Current State

**Existing files**

- `data/cleaned/file_changes/` (batch output).
- `data/metrics/file_week/`, `data/metrics/repo_week_entropy/`.
- `processing/build_metrics.py` xuất các dataset này.
- `storage/clickhouse/init.sql` (DDL).
- Không có `tools/ch_sync`.

**Existing behavior**

- Parquet đã có thể đọc bằng Spark/pandas.
- Chưa có loader vào ClickHouse.
- `init.sql` chưa mount.

**Unknowns**

- Đường dẫn Parquet risk tương lai.
- Format manifest (JSON) có cần sidecar tự sinh không.
- Cách tính checksum thư mục Parquet.

## 5. Scope

- Tạo `tools/ch_sync/`:
  - CLI `python -m tools.ch_sync`.
  - Manifest loader.
  - Registry YAML.
  - Parquet adapter (đọc schema, cột).
  - Mapping logical → ClickHouse.
  - `source_version`/`batch_id`.
  - Gọi `ClickHouseSink`.
  - `--dry-run`, `--force`, `--rebuild-daily-activity`.
- Hỗ trợ dataset:
  - cleaned file_changes;
  - file_week;
  - repo_week_entropy;
  - risk (khi có).
- Test với Parquet fixture nhỏ, mock CH hoặc container.
- README cho tool.

## 6. Out of Scope

- Tính metric.
- Join `commits` để gán `is_bugfix`.
- Sửa Parquet nguồn.
- Kafka/Git.
- API/UI.
- Thay đổi DDL/sink (CH-01).

## 7. Input Contract

- Manifest theo `parquet-sync-contract.md` §3.
- Hoặc CLI dataset + scope + `--source-version`.
- Registry theo §4.
- Parquet datasets hiện có.

## 8. Output Contract

- Rows trong ClickHouse theo schema contract.
- Ledger/staging qua sink.
- Không tạo bảng phân tích mới ngoài registry/DDL.
- Exit code 0/1/2/3.
- Log kế hoạch/row counts.

## 9. Functional Requirements

1. Validate manifest/CLI.
2. Resolve dataset path + registry.
3. Đọc Parquet schema; kiểm tra cột bắt buộc.
4. Map cột (`author_date` → `committed_at`).
5. Tính `batch_id` deterministic.
6. Kiểm tra `source_version` với ledger; từ chối cũ.
7. Chọn mode:
   - `file_changes`: append/upsert/replace.
   - metrics/entropy/risk: replace.
8. Gọi sink; commit/fail ledger.
9. Rebuild daily_activity nếu cần.
10. `--dry-run` in kế hoạch, không ghi.
11. `--force` ghi đè có log.
12. Hỗ trợ dataset mới qua registry.

## 10. Technical Constraints

- Không import `processing`/`ingestion`/`api`.
- Không chứa công thức metric.
- Không đọc Kafka/Git.
- Không sửa file nguồn.
- Không ghi nếu thiếu cột bắt buộc.
- Không ghi 0 thay NULL.
- Không chạy hai instance cùng scope.
- Đường dẫn Parquet dùng POSIX nội bộ.
- Không log secret.

## 11. Integration Requirements

- CH-01 sink.
- MET-01/ML-04 Parquet output (nếu có).
- STR-01 direct writer: serialize theo scope; `source_version`.
- API không bị ảnh hưởng.

## 12. Error Handling and Recovery

| Tình huống | Hành vi |
|---|---|
| Manifest thiếu/sai | Exit 2 |
| Parquet thiếu | Exit 1 |
| Cột bắt buộc thiếu | Fail batch |
| Checksum sai | Fail |
| Source cũ | `STALE_SOURCE`, exit 3 |
| Writer busy | `WRITER_BUSY`, exit 3 |
| CH lỗi giữa batch | Ledger failed; rerun |
| Batch committed | Skip, exit 0 |
| Scope thiếu cho replace | Fail |

## 13. GAPs and Open Decisions

- **GAP-21 (RESOLVED):** Parquet cũ thiếu manifest → bắt buộc `--source-version`; nếu không có, từ chối.
- **GAP-22 (RESOLVED):** serialize/`--force`.
- **GAP-10..13:** loader ghi NULL nếu cột thiếu; không quyết định công thức.
- **GAP-06:** không gán label; `is_bugfix` NULL nếu Parquet thiếu.
- **GAP-17:** risk Parquet do ML-04 quy định.

## 14. Acceptance Criteria

- [ ] CLI chạy `--dry-run` với Parquet hiện có.
- [ ] Load `file_changes` từ `data/cleaned` vào CH.
- [ ] Load `file_week`/`repo_week_entropy`.
- [ ] Cùng manifest hai lần → skip/không nhân đôi.
- [ ] Crash giả lập → rerun an toàn.
- [ ] `source_version` cũ → `STALE_SOURCE`.
- [ ] Thiếu cột bắt buộc → fail.
- [ ] Cột optional thiếu → NULL.
- [ ] Dataset mới qua registry.
- [ ] Không tính metric.
- [ ] Test fixture + mock/container.

## 15. Definition of Done

- Code + registry + manifest example + README.
- Test chạy được.
- Handoff ghi:
  - dataset hỗ trợ,
  - manifest/registry,
  - batch/source version,
  - lệnh chạy,
  - test,
  - GAP.
- Không sửa DDL/sink (CH-01).

## 16. Handoff Requirements

- File thay đổi.
- Manifest/registry format.
- CLI + exit code.
- Test fixture.
- Cách chạy bootstrap/backfill.
- Contract status.

## 17. Context for a Fresh Coding Session

Bạn đang viết tool ẩn Parquet → ClickHouse. Đọc `contracts/parquet-sync-contract.md`, `contracts/clickhouse-sink-contract.md`, `contracts/clickhouse-schema-contract.md`, `processing/README.md` §4. Tool chỉ map/load, không tính metric, không import `processing`. Dùng sink của CH-01. Parquet hiện có ở `data/cleaned` và `data/metrics`. Nếu thiếu manifest, yêu cầu `--source-version`.
