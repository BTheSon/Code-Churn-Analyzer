# Changelog – Tài liệu PTTK Code Churn Analyzer

## 1. Căn cứ so sánh

- **Tài liệu gốc:** `Phan_tich_thiet_ke_he_thong(3).md` – bản PTTK trước khi có yêu cầu chỉnh sửa trong chuỗi trao đổi này.
- **Tài liệu cập nhật:** `Phan_tich_thiet_ke_he_thong_PTTK_cap_nhat.md`.
- **Tài liệu kỹ thuật đi kèm:** `ghi_chu_ky_thuat.md`.
- **Phạm vi:** đối chiếu trực tiếp với tài liệu PTTK gốc, không lấy bản PTTK đã sửa ở vòng trước làm mốc gốc.
- **Thống kê dòng:** khoảng 99 dòng được thêm/thay thế và 78 dòng bị xóa/thay thế (đếm theo diff dòng; một thay đổi có thể được tính ở cả hai phía).

## 2. Các thay đổi nội dung trong PTTK

### 2.1. Tóm tắt, mục tiêu và phạm vi

- Cập nhật mô tả pipeline theo kiến trúc PTTK: Git/Ingestion → Kafka → Spark → ClickHouse → FastAPI → React.
- Loại bỏ mô tả Parquet là lớp lưu trữ chuẩn và loại bỏ ý tưởng Loader/ETL đọc Parquet để nạp ClickHouse.
- Bổ sung nguyên tắc phát triển chung PTTK và Big Data trong giai đoạn đầu: chung kiến trúc, mã nguồn và cấu trúc dữ liệu cơ bản.
- Bổ sung nguyên tắc tách dự án: khi có phần không thể tiếp tục dùng chung, sao chép mã nguồn thành hai dự án độc lập; sau đó mỗi dự án có kiến trúc và lưu trữ riêng.
- Bổ sung hai yếu tố liên kết sau khi tách: hợp đồng dữ liệu chuẩn hóa dùng chung cho dữ liệu khối lượng lớn đã phân tích và worker bất đồng bộ chạy độc lập ngoài cả hai dự án.

### 2.2. Cơ sở lý thuyết và công nghệ

- Giữ phần mô hình NLP phân loại commit `is_bugfix` bằng Spark MLlib và phần hồi quy logistic xếp hạng rủi ro.
- Cập nhật mô tả Volume: dữ liệu sau phân tích được chuẩn hóa theo schema dùng chung, không khẳng định Parquet là định dạng lưu trữ bắt buộc.
- Loại Parquet khỏi danh mục công nghệ của PTTK.
- Cập nhật mô tả Spark và ClickHouse theo luồng xử lý trực tiếp; ClickHouse là hệ quản trị lưu trữ và phục vụ truy vấn phân tích của PTTK.

### 2.3. Yêu cầu chức năng, use case và RTM

- FR-06: thay yêu cầu idempotency của Loader bằng yêu cầu kiểm soát ghi lặp tại luồng ghi ClickHouse.
- FR-11: thay mô tả lưu Parquet rồi nạp sang ClickHouse bằng lưu dữ liệu cấp tệp và kết quả phân tích trong ClickHouse; giữ yêu cầu tương thích với hợp đồng dữ liệu cơ bản.
- UC-07: cập nhật tiền điều kiện, luồng chính, luồng thay thế và hậu điều kiện để Spark ghi trực tiếp ClickHouse.
- RTM: thay mô tả `Parquet chuẩn; ClickHouse serving` bằng lưu trữ phân tích trong ClickHouse.
- NFR-06: làm rõ yêu cầu chống bản ghi logic trùng và cộng lặp dữ liệu tổng hợp tại luồng ghi ClickHouse.

### 2.4. Kiến trúc hệ thống

- Khôi phục kiến trúc PTTK không có tầng Parquet và không có Loader/ETL.
- Sơ đồ kiến trúc thể hiện Ingestion → Kafka → Spark/Spark MLlib → ClickHouse → FastAPI → React.
- Bảng giao tiếp giữa thành phần được cập nhật để Spark/Spark MLlib ghi kết quả trực tiếp vào ClickHouse.
- Bổ sung mô tả vòng đời phát triển chung, điểm sao chép thành hai dự án độc lập và vai trò của worker đồng bộ độc lập.

### 2.5. Watermark, idempotency và cơ sở dữ liệu

- Giữ yêu cầu xử lý theo tuần và các lưu ý về dữ liệu đến muộn.
- Gỡ các giải pháp gắn với Loader/Parquet khỏi bảng sự cố và phần khử trùng lặp.
- Chuyển các quyết định chưa chốt về watermark, đóng batch, replay, idempotency ClickHouse/Materialized View, mô hình và schema sang `ghi_chu_ky_thuat.md`.
- Giữ các định nghĩa schema ClickHouse đã được xác định trong bản PTTK cập nhật trước đó, nhưng loại bỏ mô tả nguồn nạp Parquet.

### 2.6. Chương 3 – môi trường và cấu trúc dự án

- Thay dòng lưu trữ chuẩn Parquet bằng ClickHouse là lưu trữ phân tích của PTTK.
- Cập nhật thư mục `storage/` thành nơi quản lý schema dữ liệu, DDL ClickHouse và Materialized View; bỏ vai trò Loader/ETL.
- Cập nhật mô tả Spark ghi kết quả trực tiếp ClickHouse.

## 3. Nội dung được giữ lại từ vòng chỉnh sửa trước

Các nội dung sau vẫn được giữ vì không mâu thuẫn với quyết định mới:

- Mô hình NLP `is_bugfix` và quy trình đánh giá với tập commit gán nhãn thủ công.
- Phân biệt `is_bugfix` với nhãn proxy dùng cho mô hình xếp hạng rủi ro.
- Thiết kế năm bảng ClickHouse và các khóa logic đã được làm rõ.
- `daily_activity` định danh theo `author_email`; `author_name` chỉ phục vụ hiển thị.
- `n_authors` đếm tác giả duy nhất theo email.
- `recent_bugfix_frequency` là đặc trưng tính trong Spark MLlib, không tự thêm thành cột `file_week_metrics`.
- `risk_score` thuộc miền 0–1 nhưng không mặc định là xác suất đã hiệu chuẩn.
- Các lưu ý về `ReplacingMergeTree`, Materialized View và nguy cơ cộng lặp khi replay.

## 4. Nội dung chuyển sang tài liệu ghi chú kỹ thuật

`ghi_chu_ky_thuat.md` được tạo mới để lưu các kỹ thuật chưa quyết định và chỉ nghiên cứu khi dự án phát triển đến giai đoạn cần thiết. File bao gồm:

1. **Thông tin cuối – nguyên tắc phát triển và tách dự án:** phát triển chung, sao chép thành hai dự án độc lập khi cần; worker độc lập; hợp đồng dữ liệu chuẩn hóa.
2. **Watermark mô phỏng realtime theo tuần:** duyệt commit đã sắp xếp theo event time, ghi theo folder tuần, chuyển tuần thì đóng batch trước và gửi sang Spark; kèm các trường hợp commit đến muộn, batch cuối, cùng timestamp và phục hồi lỗi.
3. **Đồng bộ dữ liệu:** chiều đồng bộ, delta/snapshot, checkpoint, retry, idempotency, xung đột, schema versioning, bảo mật và giám sát.
4. **Hợp đồng dữ liệu:** schema, semantics, khóa logic, versioning, định dạng trao đổi vật lý và retention.
5. **Các vấn đề pipeline/ClickHouse:** idempotency, Materialized View, NLP `is_bugfix`, risk model, feature, artifact, định nghĩa metric, vận hành Spark và API.

## 5. Những điều không được hiểu nhầm

- PTTK không sử dụng Parquet làm tầng trung gian trong kiến trúc đã cập nhật.
- Không có Loader/ETL Parquet → ClickHouse trong kiến trúc PTTK.
- Worker đồng bộ không thuộc PTTK hoặc Big Data; đây là chương trình nền độc lập do người dùng định hướng.
- Hai dự án chỉ tách thành hai codebase khi đến điểm không thể tiếp tục dùng chung; không tách ngay từ đầu.
- Hợp đồng dữ liệu chuẩn hóa dùng chung không đồng nghĩa hai dự án dùng chung database, storage engine hoặc định dạng lưu trữ nội bộ.
- Watermark theo folder tuần là phương án đang được ghi chú để nghiên cứu; chưa tự động xem là cơ chế triển khai đã hoàn tất.
- Các nội dung trong `ghi_chu_ky_thuat.md` không phải yêu cầu triển khai bắt buộc cho đến khi được quyết định và chuyển vào tài liệu thiết kế chính.

## 6. Kiểm tra sau cập nhật

- Kiểm tra các tham chiếu Parquet/Loader trong tài liệu PTTK để bảo đảm không còn nằm trong pipeline kiến trúc.
- Kiểm tra sự nhất quán giữa FR-06, FR-11, UC-07, RTM, Hình 2.2, Bảng 2.9 và Chương 3.
- Kiểm tra liên kết giữa tài liệu PTTK và `ghi_chu_ky_thuat.md`.
