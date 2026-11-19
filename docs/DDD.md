# Mo_ta_thiet_ke_CSDL_ban_nhap

# Tài liệu mô tả thiết kế cơ sở dữ liệu

**Dự án:** Code Churn Analyzer

**Trạng thái:** Bản nháp để xem xét; không thay thế tài liệu phân tích thiết kế gốc.

**Phạm vi:** Mô tả chức năng, trường dữ liệu, kiểu logic, nguồn hình thành, mục đích và liên kết của năm bảng ClickHouse.

## 1. Cơ sở và quy ước

### 1.1. Liên hệ yêu cầu

| Nhóm chức năng | Mã liên quan | Bảng chính |
| --- | --- | --- |
| Xếp hạng rủi ro tệp theo tuần | US-01, FR-09 | `file_week_metrics`, `file_week_risk` |
| Entropy theo tuần | US-02, FR-08 | `file_week_metrics`, `repo_week_entropy` |
| Code Churn theo tuần | US-03, FR-07 | `file_changes`, `file_week_metrics` |
| Hoạt động commit theo tuần/tác giả | US-04, FR-11, FR-13 | `file_changes`, `daily_activity` |
| Lọc repository/thời gian | US-05, FR-14 | Các bảng phân tích |
| Thu thập và cập nhật lịch sử | US-07, FR-02–FR-05 | `file_changes` |
| Khử trùng lặp/cập nhật gia tăng | FR-06, FR-10 | Bảng nguồn và bảng tổng hợp |
| Huấn luyện mô hình | US-08, FR-09 | `file_week_metrics`, lịch sử, `file_week_risk` |
| Giám sát pipeline | US-09, FR-15 | Trạng thái pipeline; không mặc định nằm trong năm bảng phân tích |

### 1.2. Quy ước kiểu dữ liệu

Các kiểu dưới đây là kiểu logic để mô tả; kiểu vật lý và DDL ClickHouse cần được chốt khi triển khai.

| Nhóm | Kiểu logic | Quy ước |
| --- | --- | --- |
| Định danh, đường dẫn, phiên bản | String | `repo` theo dạng `owner/name` |
| Ngày | Date | Tuần bắt đầu vào thứ Hai |
| Thời điểm | DateTime / DateTime64 | UTC; `updated_at` cần độ chính xác mili giây |
| Số lượng | Integer | Số đếm không âm trong dữ liệu hợp lệ |
| Tỷ lệ/điểm chuẩn hóa | Float | Miền 0–1; `1.0` tương ứng `100%` |
| Cờ | Boolean về ngữ nghĩa | Kiểu vật lý cần thống nhất khi viết DDL |

**Quy ước tỷ lệ:** `churn_rel`, `delete_ratio`, `entropy_norm` và `risk_score` được lưu theo thang 0–1; `1.0` là 100%. Khi hiển thị phần trăm, API/giao diện nhân giá trị với 100. `entropy_contrib` cũng dùng Float nhưng là thành phần Entropy, không mặc định là phần trăm.

**Thời gian:** Lưu UTC. `week_start` là ngày thứ Hai của tuần chứa `committed_at` (`toMonday`). `updated_at` dùng độ chính xác mili giây.

### 1.3. Khóa logic

| Bảng | Đơn vị bản ghi | Khóa logic |
| --- | --- | --- |
| `file_changes` | Một tệp trong một commit | `(repo, commit_hash, file_path)` |
| `file_week_metrics` | Một tệp/repository/tuần | `(repo, week_start, file_path)` |
| `file_week_risk` | Điểm rủi ro của một tệp/repository/tuần | `(repo, week_start, file_path)` |
| `repo_week_entropy` | Một repository/tuần | `(repo, week_start)` |
| `daily_activity` | Hoạt động một tác giả/repository/ngày | `(repo, day, author_email)` |

ClickHouse không thực thi khóa ngoại như RDBMS; các quan hệ là quan hệ logic dựa trên khóa và quy tắc tổng hợp.

## 2. Bảng `file_changes`

### 2.1. Chức năng

Bảng dữ liệu nguồn cấp tệp. Mỗi bản ghi mô tả thay đổi của một tệp trong một commit sau khi làm sạch. Đây là nguồn để tổng hợp Churn, Entropy, hoạt động theo ngày/tác giả và dữ liệu lịch sử phục vụ đặc trưng mô hình. Bảng không lưu kết quả tổng hợp tuần hoặc điểm rủi ro.

### 2.2. Các trường

| Trường | Kiểu logic | Nguồn/cách hình thành | Chức năng, mục đích và ràng buộc |
| --- | --- | --- | --- |
| `repo` | String | Cấu hình repository, dạng `owner/name` | Phân biệt repository; thành phần khóa logic |
| `commit_hash` | String | Git commit | Xác định commit; thành phần khóa logic |
| `file_path` | String | Đường dẫn tệp sau chuẩn hóa/đổi tên | Xác định tệp; thành phần khóa logic |
| `committed_at` | DateTime | Thời điểm commit trong Git | Xác định thứ tự thời gian và tuần; chuẩn hóa UTC |
| `author_name` | String | Tên hiển thị trong Git | Dùng hiển thị; không dùng làm định danh duy nhất |
| `author_email` | String | Email tác giả trong Git | Định danh tác giả ổn định để nhóm/đếm; không hiển thị email trên giao diện |
| `added_lines` | Integer | Số dòng thêm sau lọc nhiễu | Thành phần Churn và tổng dòng thêm |
| `deleted_lines` | Integer | Số dòng xóa sau lọc nhiễu | Thành phần Churn, tỷ lệ xóa và tổng dòng xóa |
| `loc_after` | Integer | Ước lượng LOC sau commit | Mẫu số Churn tương đối; phải tính theo thứ tự commit tại ingestion; cần quy tắc khi bằng 0 |
| `is_bugfix` | Boolean về ngữ nghĩa | Nhận diện commit sửa lỗi từ nội dung commit, ví dụ từ khóa `fix`, `bug` | Nhãn proxy có nhiễu để kiểm chứng mô hình, không khẳng định chắc chắn tệp có lỗi |
| `churn_type` | String/enum | Chưa có nguồn trong phạm vi hiện tại | Dự phòng Self Churn/Interactive Churn; để trống trong đồ án |
| `schema_version` | Integer | Phiên bản schema thông điệp Kafka | Nhận diện cấu trúc dữ liệu; phải có trong thông điệp theo FR-05 |
| `updated_at` | DateTime64(3) | Thời điểm ghi/cập nhật | Chọn phiên bản mới nhất trong ReplacingMergeTree; UTC, mili giây |

### 2.3. Quy tắc

- Khóa logic `(repo, commit_hash, file_path)`.
- Áp dụng FR-04 trước khi ghi: loại tệp nhị phân, thay đổi chỉ về whitespace, merge commit, tệp sinh tự động và bot; xử lý rename theo quy tắc ingestion.
- `loc_after` phải tính theo thứ tự commit lịch sử tại ingestion, không theo thứ tự thông điệp đến Kafka.
- `author_email` là định danh; `author_name` chỉ là tên hiển thị.
- `ReplacingMergeTree(updated_at)` chỉ hợp nhất bản ghi trùng khi background merge; truy vấn cần `FINAL` hoặc cách chọn phiên bản mới nhất như `argMax`.

## 3. Bảng `file_week_metrics`

### 3.1. Chức năng

Lưu các độ đo và đặc trưng theo từng tệp/repository/tuần. Bảng phục vụ dashboard Churn, tính Entropy và làm đầu vào cho mô hình xếp hạng rủi ro.

### 3.2. Các trường

| Trường | Kiểu logic | Nguồn/cách hình thành | Chức năng, mục đích và ràng buộc |
| --- | --- | --- | --- |
| `repo` | String | `file_changes.repo` | Repository; khóa logic |
| `week_start` | Date | Từ `committed_at`, tuần bắt đầu thứ Hai | Tuần phân tích; khóa logic |
| `file_path` | String | `file_changes.file_path` | Tệp được tổng hợp; khóa logic |
| `churn_abs` | Float hoặc kiểu số nguyên phù hợp | Tổng dòng thêm và xóa trong tuần | `churn_abs = N_thêm + N_xóa`; đo quy mô thay đổi |
| `churn_rel` | Float | Churn tuyệt đối chia LOC sau commit cuối tuần | `(N_thêm + N_xóa) / L_sau`; thang 0–1 theo quy ước tỷ lệ; cần xử lý `L_sau = 0` |
| `delete_ratio` | Float | Tỷ lệ dòng xóa theo định nghĩa mục 1.2 | Thang 0–1; mẫu số cụ thể cần chốt trước khi hiện thực |
| `churn_count` | Integer | Số lần tệp bị chỉnh sửa trong tuần | Đo tần suất; cần thống nhất đơn vị là commit duy nhất hay sự kiện |
| `n_authors` | Integer | Đếm tác giả duy nhất trong tuần | Đếm distinct `author_email`, không dùng `author_name` |
| `entropy_contrib` | Float | `-p_i * log2(p_i)`, với `p_i = c_i / sum(c_j)` | Đóng góp của tệp vào Entropy; Float, không mặc định là tỷ lệ phần trăm |
| `updated_at` | DateTime64(3) | Thời điểm ghi/cập nhật tổng hợp | Chọn phiên bản mới nhất; UTC, mili giây |

### 3.3. Đặc trưng sửa lỗi gần đây — DB-01

`recent_bugfix_frequency` là đặc trưng đầu vào của logistic regression. Đã chốt tính đặc trưng này trong Spark MLlib từ dữ liệu lịch sử, không lưu thành cột riêng trong `file_week_metrics`. Cửa sổ tính feature phải thuộc giai đoạn trước; nhãn `is_bugfix` dùng kiểm chứng thuộc giai đoạn sau để tránh leakage. Không thêm trường này vào schema hiện tại.

## 4. Bảng `file_week_risk`

### 4.1. Chức năng

Lưu điểm rủi ro theo tệp/repository/tuần. Tách riêng khỏi `file_week_metrics` để job MLlib ghi kết quả mô hình mà không ghi đè dữ liệu đặc trưng do job khác quản lý.

### 4.2. Các trường

| Trường | Kiểu logic | Nguồn/cách hình thành | Chức năng, mục đích và ràng buộc |
| --- | --- | --- | --- |
| `repo` | String | Dữ liệu đặc trưng | Repository; khóa logic |
| `week_start` | Date | Tuần đánh giá | Tuần phân tích; khóa logic |
| `file_path` | String | Dữ liệu đặc trưng | Tệp được chấm điểm; khóa logic |
| `risk_score` | Float | Đầu ra hồi quy logistic | Điểm xếp hạng trong miền tự nhiên 0–1; `1.0` = 100%. Không mặc định là xác suất lỗi đã hiệu chuẩn |
| `model_version` | String | Định danh mô hình đã chấm điểm | Truy vết kết quả về mô hình; convention versioning cần thiết kế khi triển khai |
| `updated_at` | DateTime64(3) | Thời điểm ghi/cập nhật | Chọn phiên bản mới nhất; UTC, mili giây |

### 4.3. Hệ số mô hình — DB-02

Tài liệu thiết kế hiện mô tả lưu hệ số mô hình và điểm rủi ro trong ClickHouse, nhưng `file_week_risk` chỉ có `risk_score`, `model_version`, `updated_at`. Đã chốt hạn chế thay đổi DB, ưu tiên lưu hệ số/artifact mô hình ở nơi khác và đánh dấu nội dung này cần theo dõi. Chưa coi nơi lưu cụ thể là quyết định cuối cùng; cần xác định model artifact store, versioning và cách truy vết khi triển khai ML.

## 5. Bảng `repo_week_entropy`

### 5.1. Chức năng

Lưu Entropy chuẩn hóa cấp repository/tuần để API/dashboard hiển thị xu hướng phân tán thay đổi giữa các tệp.

### 5.2. Các trường

| Trường | Kiểu logic | Nguồn/cách hình thành | Chức năng, mục đích và ràng buộc |
| --- | --- | --- | --- |
| `repo` | String | Repository được theo dõi | Repository; khóa logic |
| `week_start` | Date | Tuần bắt đầu thứ Hai | Tuần phân tích; khóa logic |
| `n_files` | Integer | Số `file_path` khác nhau có churn trong tuần | Số phần tử tham gia phép tính; nên là count distinct |
| `total_churn` | Integer/Float | Tổng churn các tệp tham gia Entropy | `total_churn = sum(c_i)`; thống nhất kiểu vật lý với `churn_abs` |
| `entropy_norm` | Float | `H / log2(n)` | Entropy chuẩn hóa, miền 0–1; `1.0` = 100%; tuần chỉ một tệp thay đổi được gán 0 |

### 5.3. Trường hợp biên

- Tuần chỉ có một tệp thay đổi: `entropy_norm = 0` theo FR-08.
- Tuần không có tệp thay đổi: chưa có quy tắc lưu; cần quyết định bỏ bản ghi, lưu NULL hay quy ước khác khi thiết kế xử lý.
- `total_churn` là tổng churn của các tệp tham gia Entropy và phải nhất quán với `churn_abs`.

## 6. Bảng `daily_activity`

### 6.1. Chức năng

Lưu hoạt động commit theo repository/ngày/tác giả để phục vụ biểu đồ hoạt động và thống kê đóng góp. Bảng tổng hợp từ `file_changes` thông qua Materialized View, không thay thế dữ liệu nguồn.

### 6.2. Các trường

| Trường | Kiểu logic | Nguồn/cách hình thành | Chức năng, mục đích và ràng buộc |
| --- | --- | --- | --- |
| `repo` | String | `file_changes.repo` | Repository; khóa logic |
| `day` | Date | Ngày của `committed_at` theo UTC | Ngày tổng hợp; khóa logic |
| `author_email` | String | `file_changes.author_email` | Định danh tác giả; khóa logic theo DB-03 |
| `author_name` | String | Tên hiển thị trong dữ liệu nguồn | Hiển thị tác giả; không làm khóa định danh; cần quy tắc chọn tên nếu một email có nhiều tên |
| `commits` | Integer/aggregate state | Đếm commit duy nhất theo tác giả/repo/ngày | Số commit; kiểu vật lý phải phù hợp AggregateFunction/SimpleAggregateFunction |
| `added` | Integer/aggregate state | Tổng `added_lines` | Tổng dòng thêm; cần đầu vào đã deduplicate |
| `deleted` | Integer/aggregate state | Tổng `deleted_lines` | Tổng dòng xóa; cần đầu vào đã deduplicate |

### 6.3. Định danh tác giả — DB-03

Đã chốt dùng email làm định danh trên toàn bộ logic:

- `author_email` là định danh tác giả.
- `author_name` chỉ là tên hiển thị.
- `n_authors` đếm distinct `author_email`.
- Khóa logic `daily_activity` là `(repo, day, author_email)`, không phải `(repo, day, author_name)`.
- Không hiển thị email trên giao diện.

### 6.4. Aggregate state — DB-04

Hoãn xử lý chi tiết. Khi bắt đầu hiện thực `daily_activity`/Materialized View mới nghiên cứu và chốt kiểu vật lý cho `commits`, `added`, `deleted`; lựa chọn `AggregateFunction`, `SimpleAggregateFunction` hoặc cách lưu phù hợp; và cách merge state qua nhiều batch. Kiểu logic ở bảng trên chưa phải DDL cuối cùng.

## 7. Quan hệ và luồng dữ liệu

```mermaid
erDiagram
    file_changes ||--o{ file_week_metrics : "Spark tong hop repo-file-week"
    file_week_metrics ||--o| file_week_risk : "MLlib cham diem repo-file-week"
    file_week_metrics }o--|| repo_week_entropy : "tong hop repo-week"
    file_changes ||--o{ daily_activity : "Materialized View repo-day-author"
```

Luồng khái quát:

1. Ingestion thu thập commit, trích xuất thay đổi cấp tệp, làm sạch và gửi JSON có `schema_version` vào Kafka.
2. Spark đọc Kafka và `dropDuplicates` theo `(repo, commit_hash, file_path)`.
3. Dữ liệu hợp lệ được ghi vào `file_changes`.
4. Spark tổng hợp `(repo, week_start, file_path)` để ghi `file_week_metrics`.
5. Spark tổng hợp Entropy cấp repository/tuần để ghi `repo_week_entropy`.
6. Job Spark MLlib tính điểm rủi ro và ghi `file_week_risk`.
7. Materialized View tổng hợp hoạt động ngày/tác giả vào `daily_activity`.
8. API truy vấn các bảng phù hợp để phục vụ dashboard.

### 7.1. Khử trùng lặp — DB-05

Tài liệu phân tích thiết kế đã cảnh báo Materialized View chạy tại thời điểm INSERT và không tự deduplicate. Vì vậy:

- Spark phải `dropDuplicates` trước khi ghi dữ liệu nguồn, theo `(repo, commit_hash, file_path)`.
- Không dựa vào Materialized View để loại bản ghi trùng.
- `ReplacingMergeTree` là lớp bảo vệ bổ sung, không thay thế `dropDuplicates`.
- Nếu bản ghi trùng lọt qua trước khi tổng hợp, `added`/`deleted` có thể bị cộng lặp.
- Khi nạp lại/chạy lại pipeline phải tránh INSERT lặp vào luồng làm Materialized View cộng tổng lần nữa.

`ReplacingMergeTree` chỉ hợp nhất bản ghi trùng trong background merge; truy vấn cần `FINAL` hoặc `argMax` khi cần đọc phiên bản mới nhất.

## 8. Quyết định và nội dung cần theo dõi

| Mục/mã | Nội dung | Trạng thái | Xử lý về sau |
| --- | --- | --- | --- |
| Điểm rà soát 1.2 | Nội dung đã có định nghĩa/công thức nhưng cần cân nhắc thêm khi thiết kế đến | Ghi chú để quay lại khi phát sinh | Chưa mở rộng xử lý trong tài liệu DB hiện tại |
| Điểm rà soát 1.3 | Cách thức/phương pháp triển khai | Sẽ viết trong Notion | Không tự thêm nội dung phương pháp chưa được xác nhận vào schema |
| Điểm rà soát 1.7 | Kiểu dữ liệu tỷ lệ | Đã chốt Float, `1.0` = 100% | Áp dụng cho trường tỷ lệ/điểm phù hợp |
| `model_version` | Quy tắc định danh mô hình | Có trường, convention chưa chốt | Thiết kế khi triển khai quản lý mô hình |
| `n_authors` | Định danh tác giả | Đã chốt email | Đếm distinct `author_email` |
| DB-01 | `recent_bugfix_frequency` | Đã chốt | Tính trong Spark MLlib từ lịch sử, không lưu cột riêng |
| DB-02 | Hệ số/artifact mô hình | Ưu tiên lưu ngoài ClickHouse; cần theo dõi | Xác định nơi lưu và versioning |
| DB-03 | Định danh tác giả | Đã chốt email | Áp dụng cho `n_authors`, `daily_activity` |
| DB-04 | Aggregate state của `daily_activity` | Hoãn | Nghiên cứu khi bắt đầu hiện thực |
| DB-05 | Deduplicate trước Materialized View | Đã có cảnh báo trong thiết kế | Spark `dropDuplicates` trước ghi dữ liệu nguồn |

## 9. Những điểm chưa được tự quyết định

1. `delete_ratio`: đã có ý nghĩa tỷ lệ xóa nhưng cần chốt mẫu số.
2. `churn_count`: cần thống nhất đếm commit duy nhất hay sự kiện thay đổi.
3. `churn_rel` khi `loc_after = 0`: cần quy tắc tránh chia cho 0.
4. Entropy tuần không có tệp thay đổi: cần quy tắc bỏ bản ghi/NULL/giá trị quy ước.
5. `model_version`: cần convention định danh và quản lý phiên bản.
6. `author_name` trong `daily_activity`: cần quy tắc chọn tên hiển thị nếu cùng email có nhiều tên.
7. Kiểu vật lý aggregate trong `daily_activity`: hoãn đến khi thiết kế/hiện thực Materialized View.
8. `total_churn`: logic là tổng churn các tệp tham gia Entropy; cần thống nhất kiểu vật lý và đảm bảo nhất quán với `churn_abs`.
9. `risk_score`: dùng Float 0–1 theo đầu ra logistic; không tự diễn giải là xác suất lỗi đã hiệu chuẩn.

## 10. Các mục cần xem xét sửa trong tài liệu phân tích thiết kế

Danh sách này chỉ nêu vị trí và nội dung cần xem xét; không tự sửa tài liệu gốc.

| Vị trí | Nội dung cần xem xét | Lý do |
| --- | --- | --- |
| Bảng 2.11 | Làm rõ `author_email` là định danh, `author_name` chỉ hiển thị; mô tả `is_bugfix`, `loc_after`, `updated_at` | Đồng bộ mô tả schema và định danh |
| Mục 2.4.2 — ERD | Đổi khóa `daily_activity` từ `author_name` sang `author_email`; cân nhắc lưu cả hai trường email/tên | DB-03 |
| Mục 2.4.2 — ERD | Rà soát kiểu Float cho `churn_rel`, `delete_ratio`, `entropy_contrib`, `entropy_norm`, `risk_score` | Quy ước 1.7 |
| Bảng 2.12 | Mô tả `daily_activity` theo `(repo, day, author_email)` và ghi chú aggregate state | DB-03, DB-04 |
| Mục 2.4.2 — ghi chú sau ERD | Nêu `n_authors` đếm distinct `author_email` | DB-03 |
| Mục 2.4.2 — ghi chú sau ERD | Làm rõ MV không deduplicate; Spark phải `dropDuplicates` trước khi ghi nguồn | DB-05 |
| Mục 2.5.2 | Điều chỉnh mô tả lưu hệ số mô hình: ưu tiên artifact store ngoài ClickHouse; đánh dấu cần theo dõi | DB-02 |
| Mục 2.5.2 | Nêu `recent_bugfix_frequency` tính trong Spark MLlib từ lịch sử, không lưu cột riêng | DB-01 |
| Mục 2.5.1 | Bảo đảm `dropDuplicates` diễn ra trước thao tác ghi nguồn kích hoạt MV | DB-05 |
| Mục 3.4.1 | Đồng bộ `n_authors` theo email; nêu cách tính `recent_bugfix_frequency` trong MLlib | DB-01, DB-03 |
| Các nội dung đã được đánh số 1.2 trong danh sách rà soát trước | Chỉ giữ ghi chú để quay lại khi cần; không cần viết lại công thức trong phạm vi DB này | Quyết định rà soát 1.2 |
| Nội dung đã được đánh số 1.3 trong danh sách rà soát trước | Hoàn thiện cách thức theo nội dung sẽ quản lý trong Notion | Quyết định rà soát 1.3 |

### Các mục chưa cần sửa ngay

- Không thêm cột `recent_bugfix_frequency` vào `file_week_metrics`.
- Không thêm cột hệ số logistic vào `file_week_risk` ở thời điểm này.
- Chưa chốt AggregateFunction/SimpleAggregateFunction cho `daily_activity`; để đến khi triển khai phần này.
- Không viết lại các công thức đã có trong mục 1.2 chỉ để phục vụ mô tả DB.