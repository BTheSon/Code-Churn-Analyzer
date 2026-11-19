# Ghi chú kỹ thuật – Code Churn Analyzer

> **Mục đích:** Tập hợp các kỹ thuật, cơ chế triển khai và quyết định kỹ thuật chưa được chốt. Chỉ nghiên cứu và lựa chọn khi dự án phát triển đến giai đoạn cần sử dụng. Nội dung trong file này không mặc nhiên là yêu cầu bắt buộc hoặc quyết định kiến trúc đã được phê duyệt.
>
> **Nguồn quyết định:** Các chỉ thị trực tiếp mới nhất của người dùng. Khi có mâu thuẫn, ưu tiên quyết định mới nhất đã xác nhận.

## 1. Thông tin cuối – nguyên tắc phát triển và tách hai dự án

### 1.1. Giai đoạn phát triển chung

- PTTK và Big Data sẽ phát triển chung kiến trúc, mã nguồn và cấu trúc dữ liệu cơ bản trong giai đoạn đầu.
- Cấu trúc dữ liệu cơ bản ưu tiên theo định hướng Big Data vì nội dung Big Data có thể còn thay đổi trong quá trình phát triển.
- Chưa tách dự án ngay từ đầu; chỉ tách khi xuất hiện phần không thể tiếp tục dùng chung về yêu cầu, kiến trúc hoặc triển khai.

### 1.2. Thời điểm tách dự án

- Khi đến điểm không thể dùng chung, sao chép mã nguồn hiện tại thành hai dự án độc lập: PTTK và Big Data.
- Sau khi sao chép, mỗi dự án tự phát triển kiến trúc và hệ thống lưu trữ riêng; không được tạo phụ thuộc runtime bắt buộc giữa hai dự án.
- Không hiểu việc phát triển chung ban đầu là cam kết phải duy trì một codebase duy nhất đến cuối dự án.

### 1.3. Hai yếu tố duy trì liên kết sau khi tách

Sau khi tách, hai dự án chỉ liên kết thông qua hai yếu tố dữ liệu sau:

1. **Hợp đồng dữ liệu chuẩn hóa dùng chung:** dữ liệu khối lượng lớn sau khi được phân tích/chuẩn hóa có cấu trúc thống nhất để cả hai dự án có thể hiểu và sử dụng. Đây là cấu trúc trao đổi dữ liệu, không có nghĩa hai dự án phải dùng chung database, storage engine hoặc định dạng lưu trữ nội bộ.
2. **Worker đồng bộ bất đồng bộ độc lập:** một worker chạy nền, nằm ngoài mã nguồn và kiến trúc triển khai của cả PTTK lẫn Big Data, thực hiện đồng bộ dữ liệu giữa hai nguồn lưu trữ. Worker phục vụ mục đích cá nhân, không phải thành phần sản phẩm hay module thuộc một trong hai dự án.

Các chi tiết chưa quyết định của worker gồm: chiều đồng bộ, lịch/chế độ kích hoạt, giao thức, định dạng trao đổi vật lý, checkpoint, retry/backoff, idempotency, xử lý xung đột, versioning schema, bảo mật, giám sát và khôi phục khi một nguồn lưu trữ tạm thời không khả dụng.

### 1.4. Ràng buộc về Parquet và pipeline

- Kiến trúc PTTK giữ pipeline ban đầu: Git/Ingestion → Kafka → Spark → ClickHouse → FastAPI → React.
- Loại bỏ hoàn toàn tầng Parquet và Loader/ETL khỏi kiến trúc PTTK; không đưa Parquet trở lại như một tầng trung gian bắt buộc của PTTK.
- Sau khi tách, Big Data có thể nghiên cứu lựa chọn lưu trữ theo yêu cầu riêng; chưa mặc định định dạng hoặc công nghệ lưu trữ cụ thể trong ghi chú này.
- Không đồng nhất hợp đồng dữ liệu chuẩn hóa với một định dạng file cụ thể. Hợp đồng dữ liệu cần ổn định về ý nghĩa trường và kiểu dữ liệu, còn định dạng vật lý sẽ được quyết định riêng khi triển khai.

## 2. Watermark mô phỏng realtime theo ranh giới tuần

### 2.1. Ý tưởng đang được đề xuất

Định hướng là xác định ranh giới tuần dựa trên **thời gian tạo commit (event time)** và danh sách commit đã được sắp xếp trước, thay vì kiểm tra tuần theo đồng hồ hiện tại của máy.

Luồng ý tưởng:

1. Đọc danh sách commit theo thứ tự thời gian tạo đã sắp xếp.
2. Với từng commit, làm sạch sơ bộ và chuẩn hóa bản ghi theo schema cơ bản.
3. Xác định tuần chứa commit và folder dữ liệu tương ứng.
4. Nếu folder tuần đã tồn tại, ghi bản ghi vào folder đó theo thứ tự commit.
5. Nếu gặp commit thuộc tuần mới và folder tuần đó chưa tồn tại, xem đây là tín hiệu chuyển tuần: đóng batch của tuần trước, gửi dữ liệu tuần đã đóng sang Spark xử lý/lưu trữ/huấn luyện mô hình, sau đó tạo folder tuần mới và ghi commit hiện tại.

Ví dụ minh họa:

```text
Commit A (week_45) → chuẩn hóa → ghi week_45/
Commit B (week_45) → chuẩn hóa → ghi tiếp week_45/
Commit C (week_46) → đóng week_45/ → gửi batch week_45 sang Spark
                    → tạo week_46/ → ghi Commit C
```

Đây là phương án mô phỏng realtime theo batch tuần. Chưa chốt folder là nơi lưu raw text cuối cùng hay chỉ là vùng staging trước khi đưa dữ liệu qua Kafka/Spark. Kiến trúc PTTK đã chốt vẫn giữ Kafka → Spark → ClickHouse; không được tự suy ra rằng folder tuần thay thế Kafka.

### 2.2. Các vấn đề phải nghiên cứu khi triển khai

- **Commit đến muộn:** commit thuộc tuần đã đóng xuất hiện sau đó thì mở lại batch, tạo batch hiệu chỉnh hay đưa vào luồng late-event?
- **Đóng batch cuối:** khi danh sách commit kết thúc mà chưa xuất hiện commit của tuần kế tiếp, điều kiện nào sẽ đóng batch cuối?
- **Commit trùng thời điểm:** tiêu chí sắp xếp phụ khi nhiều commit có cùng timestamp là gì (ví dụ commit hash hoặc thứ tự topo của Git)?
- **Thời gian commit:** dùng author date hay committer date? Xử lý timestamp bất thường, timezone và commit bị sửa lịch sử như thế nào?
- **Ranh giới tuần:** quy ước UTC hay timezone khác; tuần bắt đầu thứ Hai hay quy ước khác; cần nhất quán với `week_start` trong ClickHouse.
- **Folder tuần đã tồn tại:** làm sao nhận biết batch đã đóng hay vẫn đang ghi; cần manifest/trạng thái batch hay không?
- **Đảm bảo ghi đầy đủ:** xử lý khi tiến trình dừng giữa lúc ghi file, khi folder tồn tại nhưng dữ liệu chưa hoàn chỉnh, hoặc khi gửi batch sang Spark thất bại.
- **Retry và replay:** làm sao gửi lại batch mà không tạo dữ liệu trùng hoặc cộng lặp Materialized View?
- **Thứ tự xử lý:** bảo đảm thứ tự commit trong một repository; có cần thứ tự toàn cục giữa nhiều repository hay xử lý độc lập theo repository?
- **Tương tác Kafka:** xác định dữ liệu tuần được đưa vào Kafka trước Spark theo cách nào để vừa giữ kiến trúc pipeline vừa có thể đóng batch theo tuần.

## 3. Đồng bộ dữ liệu giữa hai dự án

Các nội dung dưới đây chưa được quyết định; chỉ khảo sát khi bắt đầu xây dựng worker:

- Worker đồng bộ một chiều hay hai chiều; nếu hai chiều thì quy tắc ưu tiên khi hai bên cùng sửa dữ liệu.
- Đồng bộ toàn bộ snapshot hay chỉ đồng bộ delta/change set.
- Định danh bản ghi và khóa đồng bộ xuyên hai database độc lập.
- Cơ chế idempotency để chạy lại worker không nhân đôi dữ liệu.
- Checkpoint/cursor để tiếp tục từ vị trí đồng bộ gần nhất.
- Retry, exponential backoff, dead-letter/quarantine cho bản ghi lỗi.
- Schema versioning và chuyển đổi dữ liệu giữa phiên bản contract.
- Xử lý xóa, cập nhật, dữ liệu đến muộn và xung đột phiên bản.
- Cơ chế xác thực, mã hóa, bảo vệ thông tin nhạy cảm trong dữ liệu.
- Logging, metrics, cảnh báo, đối soát số lượng/hash và quy trình khôi phục.
- Worker chạy ở đâu, lịch chạy, giới hạn tài nguyên và cách backup cấu hình.

## 4. Hợp đồng dữ liệu chuẩn hóa dùng chung

Cần chốt khi cấu trúc dữ liệu của Big Data và PTTK bắt đầu có khác biệt:

- Danh sách trường bắt buộc/tùy chọn, kiểu dữ liệu, đơn vị, timezone và semantics.
- Khóa logic và quy tắc định danh repository, commit, file path, tác giả.
- Phân biệt raw Git metadata, dữ liệu cấp tệp đã chuẩn hóa, metrics tổng hợp và kết quả mô hình.
- Cách biểu diễn rename/delete/binary/merge commit và dữ liệu bị loại qua bước làm sạch.
- Versioning, backward/forward compatibility và chính sách migration.
- Định dạng trao đổi vật lý (JSON/NDJSON/CSV/columnar hoặc lựa chọn khác), compression, partitioning, naming convention và manifest.
- Quy tắc lưu giữ dữ liệu lớn, retention, archive và khả năng tái xử lý từ raw data.

## 5. Các quyết định kỹ thuật còn mở trong pipeline và ClickHouse

### 5.1. Watermark, tuần và dữ liệu đến muộn

- Cách hiện thực watermark trong Spark phù hợp với replay nhiều repository.
- Phạm vi watermark toàn cục hay theo repository.
- Quy trình đóng/mở lại tuần và cập nhật tuần đã tính.
- Tương tác giữa folder batch tuần, Kafka, Spark checkpoint và sink ClickHouse.

### 5.2. Tính idempotent khi ghi ClickHouse

- `dropDuplicates` ở Spark không tự bảo đảm rằng Materialized View không cộng lặp khi dữ liệu được phát lại.
- `ReplacingMergeTree` chỉ hợp nhất phiên bản trong background merge, không phải unique constraint tức thời.
- Cần lựa chọn chiến lược ghi idempotent: staging/replace phạm vi xác định, bảng aggregate có thể tái tạo, hoặc phương án khác.
- Cần xác định cách khôi phục khi Spark dừng sau khi ClickHouse đã nhận một phần batch.

### 5.3. Mô hình NLP `is_bugfix`

- Cách tạo weak label từ từ khóa `fix`, `bug` và các biến thể.
- Danh sách từ khóa bị loại khỏi feature để tránh mô hình chỉ học lại luật gán nhãn.
- Cách chia tập train/validation/test theo thời gian.
- Quy trình gán nhãn thủ công và đánh giá trên khoảng 200 commit; tiêu chí precision, recall, F1.
- Cách quản lý phiên bản mô hình và tái huấn luyện.

### 5.4. Mô hình xếp hạng rủi ro

- `recent_bugfix_frequency` cần được liệt kê nhất quán trong danh sách feature và quy tắc tính; hiện định hướng là tính trong Spark MLlib, không mặc định thêm cột vào `file_week_metrics`.
- Chốt scoring chạy trong streaming hay job MLlib riêng.
- Chốt cách lưu model artifact, hệ số và `model_version`; không mặc định lưu artifact trong ClickHouse.
- Xác định `risk_score` là điểm xếp hạng hay xác suất đã hiệu chuẩn; hiện chỉ cam kết miền giá trị 0–1, không mặc định là xác suất.
- Định nghĩa nhãn proxy, cửa sổ dự báo và cách tránh temporal leakage.

### 5.5. Các định nghĩa metric và schema còn mở

- `delete_ratio`: mẫu số và cách xử lý khi mẫu số bằng 0.
- `churn_count`: đếm commit duy nhất hay số sự kiện/tác động tệp.
- `churn_rel`: quy tắc khi `loc_after = 0`.
- Entropy khi tuần không có tệp thay đổi hoặc chỉ có một tệp.
- `author_name` hiển thị khi một `author_email` có nhiều tên.
- Kiểu aggregate state và quy tắc cập nhật của `daily_activity` Materialized View.
- Định nghĩa `total_churn` phải nhất quán giữa `repo_week_entropy` và `file_week_metrics`.
- Quy tắc xử lý rename và đường dẫn cũ/mới trong khóa dữ liệu.

### 5.6. Vận hành và hiệu năng Spark

- Khi nào bật RocksDB State Store và cách chọn block cache/compaction theo số đo.
- Số partition Kafka/Spark và mức độ xử lý song song phù hợp phần cứng.
- Data skew, salting, broadcast join, partition pruning.
- Small files, compaction, trigger và kích thước batch.
- Checkpoint retention, restart, replay và xử lý backpressure.

### 5.7. API và tính nhất quán tài liệu

- Rà soát tên endpoint giữa FR, UC, RTM, sequence diagram và bảng API.
- Chốt response schema, pagination, filter, error model và thời điểm dữ liệu được xem là cập nhật.
- Xác định trạng thái pipeline trả về qua `/health` và cách đo độ trễ end-to-end.

## 6. Quy tắc cập nhật file ghi chú

- Chỉ thêm vào đây những kỹ thuật/chính sách chưa quyết định hoặc chỉ cần nghiên cứu ở giai đoạn sau.
- Khi một vấn đề được quyết định, chuyển quyết định đã chốt vào tài liệu thiết kế chính và ghi trạng thái/ngày quyết định tại đây; không để ghi chú cũ bị hiểu nhầm là phương án hiện hành.
- Không tự biến ví dụ minh họa thành thông số cấu hình.
- Không tự chọn công nghệ hoặc cơ chế thay người dùng.
