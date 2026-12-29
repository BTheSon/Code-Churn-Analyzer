**TRƯỜNG ĐẠI HỌC QUY NHƠN**

**KHOA CÔNG NGHỆ THÔNG TIN**

**ĐỒ ÁN CÔNG NGHỆ PHẦN MỀM 1**

**XÂY DỰNG ỨNG DỤNG PHÂN TÍCH HOẠT ĐỘNG VÀ BIẾN ĐỘNG MÃ NGUỒN**

| **Sinh viên**       | **Bùi Thế Sơn**           |
|---------------------|---------------------------|
| **Mã số sinh viên** | **4651190020**            |
| **Chuyên ngành**    | **Kỹ thuật phần mềm**     |
| **Khóa học**        | **K46**                   |
| **Người hướng dẫn** | **ThS. Đinh Thị Mỹ Cảnh** |

**Quy Nhơn, tháng 12 năm 2026**

# LỜI CẢM ƠN

Em xin chân thành cảm ơn ThS. Đinh Thị Mỹ Cảnh đã tận tình hướng dẫn trong suốt quá trình thực hiện đồ án. Em cũng xin cảm ơn quý thầy cô Khoa Công nghệ thông tin, Trường Đại học Quy Nhơn đã truyền đạt kiến thức nền tảng, cùng gia đình và bạn bè đã động viên, hỗ trợ em hoàn thành đồ án này.

# MỤC LỤC
- [LỜI CẢM ƠN](#lời-cảm-ơn)
- [DANH MỤC BẢNG BIỂU](#danh-mục-bảng-biểu)
- [DANH MỤC CÁC CHỮ VIẾT TẮT](#danh-mục-các-chữ-viết-tắt)
- [DANH MỤC HÌNH ẢNH/BIỂU ĐỒ/SƠ ĐỒ](#danh-mục-hình-ảnhbiểu-đồsơ-đồ)
- [TÓM TẮT](#tóm-tắt)
- [CHƯƠNG 1: TỔNG QUAN](#chương-1-tổng-quan)
  - [1.1. Giới thiệu chung về đề tài](#11-giới-thiệu-chung-về-đề-tài)
    - [1.1.1. Lý do chọn đề tài](#111-lý-do-chọn-đề-tài)
    - [1.1.2. Mục tiêu đề tài](#112-mục-tiêu-đề-tài)
    - [1.1.3. Đối tượng và phạm vi nghiên cứu](#113-đối-tượng-và-phạm-vi-nghiên-cứu)
    - [1.1.4. Phương pháp nghiên cứu](#114-phương-pháp-nghiên-cứu)
  - [1.2. Tổng quan về phân tích biến động mã nguồn](#12-tổng-quan-về-phân-tích-biến-động-mã-nguồn)
    - [1.2.1. Code Churn tuyệt đối và tương đối](#121-code-churn-tuyệt-đối-và-tương-đối)
    - [1.2.2. Entropy của sự thay đổi mã nguồn](#122-entropy-của-sự-thay-đổi-mã-nguồn)
    - [1.2.3. Self Churn và Interactive Churn](#123-self-churn-và-interactive-churn)
    - [1.2.4. Mô hình xếp hạng rủi ro và nhãn kiểm chứng](#124-mô-hình-xếp-hạng-rủi-ro-và-nhãn-kiểm-chứng)
    - [1.2.5. Đặc trưng dữ liệu lớn của lịch sử thay đổi mã nguồn](#125-đặc-trưng-dữ-liệu-lớn-của-lịch-sử-thay-đổi-mã-nguồn)
  - [1.3. Một số ứng dụng tương tự](#13-một-số-ứng-dụng-tương-tự)
  - [1.4. Công nghệ sử dụng](#14-công-nghệ-sử-dụng)
    - [1.4.1. Tóm tắt các công nghệ sử dụng](#141-tóm-tắt-các-công-nghệ-sử-dụng)
    - [1.4.2. Công nghệ phát triển phía Front-end](#142-công-nghệ-phát-triển-phía-front-end)
    - [1.4.3. Công nghệ phát triển phía Back-end và thu thập dữ liệu](#143-công-nghệ-phát-triển-phía-back-end-và-thu-thập-dữ-liệu)
    - [1.4.4. Công nghệ xử lý dữ liệu lớn](#144-công-nghệ-xử-lý-dữ-liệu-lớn)
    - [1.4.5. Hệ quản trị cơ sở dữ liệu ClickHouse](#145-hệ-quản-trị-cơ-sở-dữ-liệu-clickhouse)
    - [1.4.6. Học máy với Spark MLlib](#146-học-máy-với-spark-mllib)
    - [1.4.7. Các công cụ hỗ trợ](#147-các-công-cụ-hỗ-trợ)
- [CHƯƠNG 2: ĐẶC TẢ YÊU CẦU VÀ PHÂN TÍCH – THIẾT KẾ HỆ THỐNG](#chương-2-đặc-tả-yêu-cầu-và-phân-tích--thiết-kế-hệ-thống)
  - [2.1. Yêu cầu người dùng](#21-yêu-cầu-người-dùng)
    - [2.1.1. Khảo sát các bên liên quan](#211-khảo-sát-các-bên-liên-quan)
    - [2.1.2. Xác định người dùng hệ thống](#212-xác-định-người-dùng-hệ-thống)
    - [2.1.3. Mô tả yêu cầu người dùng](#213-mô-tả-yêu-cầu-người-dùng)
    - [2.1.4. Biểu đồ ca sử dụng tổng quan](#214-biểu-đồ-ca-sử-dụng-tổng-quan)
  - [2.2. Đặc tả yêu cầu hệ thống](#22-đặc-tả-yêu-cầu-hệ-thống)
    - [2.2.1. Yêu cầu chức năng](#221-yêu-cầu-chức-năng)
    - [2.2.2. Yêu cầu phi chức năng](#222-yêu-cầu-phi-chức-năng)
    - [2.2.3. Ma trận truy xuất yêu cầu (RTM)](#223-ma-trận-truy-xuất-yêu-cầu-rtm)
  - [2.3. Kiến trúc hệ thống](#23-kiến-trúc-hệ-thống)
    - [2.3.1. Kiến trúc tổng quan](#231-kiến-trúc-tổng-quan)
    - [2.3.2. Mô hình xử lý luồng và cập nhật theo phạm vi tuần](#232-mô-hình-xử-lý-luồng-và-cập-nhật-theo-phạm-vi-tuần)
    - [2.3.3. Khử trùng lặp và kiểm soát tính idempotent khi cập nhật](#233-khử-trùng-lặp-và-kiểm-soát-tính-idempotent-khi-cập-nhật)
  - [2.4. Thiết kế cơ sở dữ liệu](#24-thiết-kế-cơ-sở-dữ-liệu)
    - [2.4.1. Lược đồ thông điệp Kafka và bảng dữ liệu thô](#241-lược-đồ-thông-điệp-kafka-và-bảng-dữ-liệu-thô)
    - [2.4.2. Các bảng trong ClickHouse và quan hệ giữa chúng](#242-các-bảng-trong-clickhouse-và-quan-hệ-giữa-chúng)
  - [2.5. Thiết kế hành vi của hệ thống](#25-thiết-kế-hành-vi-của-hệ-thống)
    - [2.5.1. Luồng nạp dữ liệu và cập nhật gia tăng](#251-luồng-nạp-dữ-liệu-và-cập-nhật-gia-tăng)
    - [2.5.2. Luồng tính độ đo và huấn luyện xếp hạng rủi ro](#252-luồng-tính-độ-đo-và-huấn-luyện-xếp-hạng-rủi-ro)
    - [2.5.3. Trình tự xem bảng xếp hạng rủi ro](#253-trình-tự-xem-bảng-xếp-hạng-rủi-ro)
  - [2.6. Thiết kế giao diện](#26-thiết-kế-giao-diện)
- [CHƯƠNG 3: XÂY DỰNG HỆ THỐNG](#chương-3-xây-dựng-hệ-thống)
  - [3.1. Môi trường phát triển và quản lý mã nguồn](#31-môi-trường-phát-triển-và-quản-lý-mã-nguồn)
  - [3.2. Cấu trúc dự án](#32-cấu-trúc-dự-án)
  - [3.3. Môi trường triển khai thử nghiệm](#33-môi-trường-triển-khai-thử-nghiệm)
  - [3.4. Hiện thực các thành phần chính](#34-hiện-thực-các-thành-phần-chính)
    - [3.4.1. Thu thập, xử lý luồng và tính độ đo bằng Apache Spark](#341-thu-thập-xử-lý-luồng-và-tính-độ-đo-bằng-apache-spark)
    - [3.4.2. API đọc dữ liệu](#342-api-đọc-dữ-liệu)
- [CHƯƠNG 4: KIỂM THỬ](#chương-4-kiểm-thử)
  - [4.1. Kế hoạch kiểm thử hệ thống](#41-kế-hoạch-kiểm-thử-hệ-thống)
  - [4.2. Thiết kế test cases](#42-thiết-kế-test-cases)
  - [4.3. Thực thi test cases](#43-thực-thi-test-cases)
    - [4.3.1. Kết quả kiểm thử chức năng](#431-kết-quả-kiểm-thử-chức-năng)
    - [4.3.2. Kết quả đo hiệu năng và đánh giá xếp hạng](#432-kết-quả-đo-hiệu-năng-và-đánh-giá-xếp-hạng)
    - [4.3.3. Nguồn số liệu và phạm vi kiểm chứng](#433-nguồn-số-liệu-và-phạm-vi-kiểm-chứng)
    - [4.3.4. Kiểm thử bổ sung ngày 29/12/2026](#434-kiểm-thử-bổ-sung-ngày-29122026)
- [CHƯƠNG 5: KẾT LUẬN](#chương-5-kết-luận)
  - [5.1. Hạn chế còn tồn tại](#51-hạn-chế-còn-tồn-tại)
  - [5.2. Hướng phát triển tương lai](#52-hướng-phát-triển-tương-lai)
- [TÀI LIỆU THAM KHẢO](#tài-liệu-tham-khảo)
# DANH MỤC BẢNG BIỂU

Bảng 1.1. Kế hoạch thực hiện đề tài

Bảng 1.2. Đặc trưng dữ liệu lớn thể hiện trong đề tài

Bảng 1.3. So sánh một số công cụ tương tự

Bảng 1.4. Tổng hợp công nghệ sử dụng

Bảng 2.1. Các loại người dùng của hệ thống

Bảng 2.2. Danh sách yêu cầu người dùng (user story)

Bảng 2.3. Danh sách yêu cầu chức năng

Bảng 2.4. Đặc tả use case UC-01 – Xem bảng xếp hạng rủi ro của tệp

Bảng 2.5. Đặc tả use case UC-02 – Xem chuỗi Entropy theo tuần

Bảng 2.6. Đặc tả use case UC-07 – Thu thập lịch sử và cập nhật commit mới

Bảng 2.7. Danh sách yêu cầu phi chức năng

Bảng 2.8. Ma trận truy xuất yêu cầu (RTM)

Bảng 2.9. Giao tiếp giữa các thành phần

Bảng 2.10. Sự cố có thể gặp và phương án xử lý

Bảng 2.11. Các trường của bản ghi cấp tệp (thông điệp Kafka và bảng file_changes)

Bảng 2.12. Vai trò của các bảng trong ClickHouse

Bảng 2.13. Thành phần giao diện và nguồn dữ liệu

Bảng 3.1. Công cụ và môi trường phát triển

Bảng 3.2. Ý nghĩa các thư mục của dự án

Bảng 3.3. Các endpoint của API

Bảng 4.1. Nội dung, phương pháp và tiêu chí đạt của kiểm thử hệ thống

Bảng 4.2. Danh sách ca kiểm thử

Bảng 4.3. Kết quả thực thi test cases

Bảng 4.4. Kết quả đo hiệu năng và đánh giá xếp hạng

# DANH MỤC CÁC CHỮ VIẾT TẮT

| **Chữ viết tắt** | **Ý nghĩa**                                   |
|------------------|-----------------------------------------------|
| API              | Application Programming Interface             |
| CSDL             | Cơ sở dữ liệu                                 |
| DaC              | Documentation as Code                         |
| FR / NFR         | Functional / Non-Functional Requirement       |
| JSON             | JavaScript Object Notation                    |
| KRaft            | Kafka Raft (chế độ Kafka không cần Zookeeper) |
| LOC              | Lines of Code – số dòng mã                    |
| MLlib            | Machine Learning library của Apache Spark     |
| OLAP             | Online Analytical Processing                  |
| OOM              | Out-Of-Memory                                 |
| RTM              | Requirements Traceability Matrix              |
| SPA              | Single Page Application                       |
| SRS              | Software Requirements Specification           |
| TC               | Test Case                                     |
| UC / US          | Use Case / User Story                         |

# DANH MỤC HÌNH ẢNH/BIỂU ĐỒ/SƠ ĐỒ

Hình 2.1. Biểu đồ use case tổng quan

Hình 2.2. Kiến trúc tổng quan của hệ thống

Hình 2.3. Sơ đồ quan hệ giữa các bảng trong ClickHouse

Hình 2.4. Luồng nạp dữ liệu và cập nhật gia tăng

Hình 2.5. Sơ đồ tuần tự xem bảng xếp hạng rủi ro

Hình 2.6. Wireframe giao diện dashboard

Hình 4.1. Dashboard SQLite trong 12 tuần

Hình 4.2. Dashboard PostgreSQL trong 4 tuần và bảng rủi ro tuần 09/11/2026

# TÓM TẮT

Chất lượng phần mềm gắn chặt với cách mã nguồn thay đổi theo thời gian: mật độ lỗi và rủi ro bảo mật hiếm khi xuất hiện ngẫu nhiên mà thường là hệ quả của những biến động mã nguồn. Các thống kê sẵn có trên GitHub chủ yếu dừng ở mức đếm số commit hoặc số dòng thay đổi, thiếu ngữ cảnh về kích thước tệp và mức độ phân tán của thay đổi. Trong phát triển phần mềm, nguồn lực review và kiểm thử luôn hạn chế nên nhóm cần biết nên ưu tiên tệp mã nguồn nào. Nhiều nghiên cứu cho thấy mật độ lỗi và rủi ro bảo mật có liên quan đến cách mã nguồn thay đổi theo thời gian, chẳng hạn tệp bị sửa nhiều so với kích thước của nó hoặc thay đổi rải rác trên nhiều tệp. Mục đích của việc phân tích biến động mã nguồn là biến lịch sử thay đổi thành chỉ báo rủi ro để hỗ trợ ra quyết định: (1) chọn tệp cần review và kiểm thử trước, (2) xác định khu vực cần rà soát bảo mật, (3) phát hiện giai đoạn thay đổi phân tán, dấu hiệu kiến trúc đang suy thoái. Đồ án thiết kế ứng dụng web phân tích hoạt động và biến động mã nguồn của các repository GitHub, tích hợp các độ đo đã được kiểm chứng trong nghiên cứu kỹ nghệ phần mềm: Code Churn tuyệt đối và tương đối (Nagappan và Ball, 2005) và Entropy của sự thay đổi mã nguồn (Hassan, 2009).

Hệ thống được thiết kế để thu thập lịch sử Git của khoảng 10–20 repository mã nguồn mở bằng `git clone`/`git fetch`/`git log --numstat -z`, phân tích raw log bằng bộ phân tích Rust (`churn-parser`), khôi phục `loc_after` theo chuỗi first-parent và làm sạch dữ liệu (loại tệp nhị phân, dòng `0/0`, merge commit, tệp sinh tự động và tài khoản bot; phần lọc thay đổi chỉ khoảng trắng và gộp tệp đổi tên được hoãn sang hướng mở rộng), truyền qua Apache Kafka và nạp idempotent vào ClickHouse bằng Apache Spark Structured Streaming. Việc tính và cập nhật Code Churn, Entropy theo phạm vi tuần bị ảnh hưởng được thực hiện bằng tác vụ Spark batch/scoped (kèm công cụ đồng bộ Parquet `tools/ch_sync`), kết hợp 7 endpoint API chỉ đọc trên FastAPI và dashboard React. Tệp mã nguồn được xếp hạng rủi ro bằng hồi quy logistic (Spark MLlib); nhãn commit sửa lỗi `is_bugfix` được tạo bằng quy trình phân loại văn bản theo hướng NLP/ML và lưu ở Parquet trung gian. Đặc tả yêu cầu được trình bày theo tinh thần IEEE 830 kèm Ma trận truy xuất yêu cầu (RTM).

Trong 14 ca kiểm thử, 7 ca đạt, 6 ca đạt một phần và 1 ca chưa đạt theo tiêu chí của Bảng 4.2. Trên dữ liệu của 9 repository, cả 7 endpoint có thời gian phản hồi `p95` dưới 100 ms. Độ trễ trung vị từ khi gửi sự kiện vào Kafka đến khi truy vấn được trong ClickHouse là 11,093 giây. Trên tập kiểm tra của SQLite, mô hình xếp hạng đạt `precision@10 = 1,00` so với `0,70` của phương pháp xếp hạng theo Churn tuyệt đối. Kiểm thử bổ sung phát hiện số liệu tổng hợp cũ vẫn còn khi tuần được tính lại mất toàn bộ dữ liệu nguồn. Các phép đo hiện có chưa xác nhận thời gian chạy đầy đủ trên tập dữ liệu mục tiêu.

**Từ khóa:** Code Churn, Entropy của sự thay đổi, phân tích biến động mã nguồn, xếp hạng rủi ro, Kafka, Spark Structured Streaming, ClickHouse.

# CHƯƠNG 1: TỔNG QUAN

Chương này trình bày lý do chọn đề tài, mục tiêu, phạm vi và phương pháp nghiên cứu; cơ sở lý thuyết về các độ đo biến động mã nguồn; khảo sát một số công cụ tương tự và các công nghệ được sử dụng trong đồ án.

## 1.1. Giới thiệu chung về đề tài

### 1.1.1. Lý do chọn đề tài

Các hệ thống phần mềm hiện đại thay đổi liên tục trong suốt vòng đời dự án. Mật độ lỗi (defect density) và các rủi ro bảo mật hiếm khi xuất hiện ngẫu nhiên; chúng thường là hệ quả của những biến động trong mã nguồn, sự thiếu giao tiếp giữa các lập trình viên hoặc sự suy thoái kiến trúc theo thời gian. Việc đo lường và theo dõi các biến động này giúp nhóm phát triển phát hiện sớm những khu vực mã nguồn có rủi ro cao.

Hiện nay, các công cụ thống kê trên GitHub chủ yếu dừng ở mức đếm số commit hoặc số dòng mã thay đổi. Cách đếm này thiếu ngữ cảnh về kích thước tệp, về việc ai là người sửa mã của ai và về mức độ phân tán của các thay đổi. Trong khi đó, nhiều nghiên cứu kỹ nghệ phần mềm đã chứng minh một số độ đo có tương quan mạnh với mật độ lỗi, như Code Churn tương đối \[10\], Interactive Churn \[8\] và Entropy của sự thay đổi mã nguồn \[6\]. Các độ đo này chưa được tích hợp thành một ứng dụng web trực quan, có khả năng xử lý lượng dữ liệu lớn và hiển thị gần thời gian thực.

Dữ liệu lịch sử thay đổi mã nguồn có các đặc trưng phù hợp để khảo sát bài toán dữ liệu lớn: khối lượng tích lũy đáng kể, phát sinh theo thời gian, đa dạng về định dạng, chứa nhiễu và có thể xuất hiện bản ghi trùng lặp. Vì vậy, đề tài sử dụng Apache Kafka cho luồng thu thập, trung chuyển và xử lý; ClickHouse làm hệ quản trị lưu trữ và phục vụ truy vấn phân tích. Bên cạnh đó, đề tài áp dụng quy trình phát triển phần mềm gồm đặc tả yêu cầu, thiết kế kiến trúc, xây dựng, kiểm thử và truy vết yêu cầu. Từ những lý do trên, đề tài “Xây dựng ứng dụng phân tích hoạt động và biến động mã nguồn” được chọn nhằm cung cấp công cụ hỗ trợ đánh giá rủi ro phần mềm dựa trên lịch sử thay đổi mã nguồn.

### 1.1.2. Mục tiêu đề tài

Áp dụng quy trình phát triển phần mềm và các công nghệ xử lý dữ liệu lớn để xây dựng ứng dụng web phân tích hoạt động và biến động mã nguồn của các kho lưu trữ trên GitHub, với các mục tiêu cụ thể:

- Thu thập lịch sử Git của các repository được theo dõi (git clone/git fetch) và làm sạch thành dữ liệu cấp tệp.

- Tính các độ đo biến động mã nguồn: Code Churn tuyệt đối và tương đối, Entropy của sự thay đổi mã nguồn.

- Xếp hạng rủi ro của tệp bằng hồi quy logistic.

- Lưu trữ và truy vấn dữ liệu phân tích với tốc độ cao; cung cấp API đọc dữ liệu.

- Trực quan hóa kết quả trên dashboard gần thời gian thực: biểu đồ Entropy, Code Churn theo tuần, hoạt động commit theo tuần và theo tác giả, bảng xếp hạng rủi ro của tệp.

- Xây dựng bộ tài liệu đặc tả yêu cầu kèm Ma trận truy xuất yêu cầu (RTM).

Mục đích của việc phân tích biến động mã nguồn là hỗ trợ ra quyết định khi nguồn lực review và kiểm thử có hạn: biết nên ưu tiên tệp nào và giai đoạn nào cần chú ý. Cụ thể, kết quả phân tích phục vụ ba nhóm người dùng:

- Nhà phát triển chọn tệp cần review và kiểm thử trước, dựa trên bảng xếp hạng rủi ro.

- Quản lý dự án theo dõi mức biến động và đóng góp của từng tác giả, phát hiện giai đoạn thay đổi phân tán bất thường (Entropy tăng cao) để kịp điều chỉnh kế hoạch.

- Chuyên gia bảo mật xác định khu vực mã nguồn biến động mạnh cần rà soát trước.

### 1.1.3. Đối tượng và phạm vi nghiên cứu

**Đối tượng nghiên cứu:** dữ liệu lịch sử thay đổi mã nguồn và hoạt động của các repository trên GitHub (commit cùng tác giả, thời điểm và tệp thay đổi); các độ đo biến động mã nguồn (Code Churn tuyệt đối và tương đối, Entropy của sự thay đổi); kiến trúc phần mềm và các công nghệ sử dụng trong hệ thống (Apache Kafka, Apache Spark, ClickHouse); người dùng của hệ thống (nhà phát triển, quản lý dự án, chuyên gia bảo mật).

**Phạm vi nghiên cứu:** thiết kế ứng dụng web với các chức năng thu thập dữ liệu, xử lý và tính toán độ đo, lưu trữ và truy vấn phân tích, trực quan hóa trên dashboard. Hệ thống theo dõi khoảng 10–20 repository mã nguồn mở phổ biến (ví dụ React, FastAPI, ClickHouse), lấy lịch sử bằng git clone/git fetch để phù hợp tài nguyên phần cứng; không dùng GitHub API, không phân tích pull request và issue. PTTK và Big Data được phát triển chung kiến trúc, mã nguồn và cấu trúc dữ liệu cơ bản trong giai đoạn đầu. Khi xuất hiện phần không thể tiếp tục dùng chung, mã nguồn được sao chép thành hai dự án độc lập, mỗi dự án tự phát triển kiến trúc và lưu trữ riêng. Cấu trúc dữ liệu cơ bản ưu tiên theo định hướng Big Data và được duy trì tương thích thông qua hợp đồng dữ liệu chuẩn. Self Churn và Interactive Churn được nghiên cứu như hướng mở rộng, nằm ngoài phạm vi thực hiện.

### 1.1.4. Phương pháp nghiên cứu

- Khảo sát các công cụ và nghiên cứu liên quan đến phân tích hoạt động và biến động mã nguồn để xác định điểm khác biệt và các chức năng cần có.

- Phát triển phần mềm theo mô hình Agile/Scrum, chia thành các vòng lặp: hạ tầng và thu thập dữ liệu → xử lý luồng và tính độ đo → API và giao diện → kiểm thử và hoàn thiện.

- Quản lý tài liệu theo hướng “Documentation as Code”: tài liệu viết bằng Markdown, lưu cùng mã nguồn trên Git.

- Thực nghiệm và đánh giá: kiểm thử hiệu năng truy vấn và khả năng chịu tải, đối chiếu kết quả độ đo với dữ liệu thực tế của các repository được theo dõi.

Kế hoạch thực hiện đề tài được tóm tắt ở Bảng 1.1.

***Bảng 1.1. Kế hoạch thực hiện đề tài***

| **STT** | **Nội dung thực hiện**         | **Thời gian**      | **Kết quả dự kiến**                                                                                                                                    |
|---------|--------------------------------|--------------------|--------------------------------------------------------------------------------------------------------------------------------------------------------|
| 1       | Phân tích và thiết kế hệ thống | 16/10 – 07/11/2026 | Khảo sát nghiệp vụ, danh sách yêu cầu (FR/NFR), bảng so sánh công nghệ, sơ đồ use case, lược đồ CSDL, kiến trúc hệ thống, sơ đồ lớp/tuần tự, wireframe |
| 2       | Cài đặt và lập trình hệ thống  | 08/11 – 05/12/2026 | Mã nguồn front-end và back-end, pipeline Kafka → Spark → ClickHouse, bản chạy thử (demo)                                                               |
| 3       | Kiểm thử, tối ưu và triển khai | 06/12 – 19/12/2026 | Bộ test cases, báo cáo kiểm thử, bản triển khai bằng Docker Compose                                                                                    |
| 4       | Viết báo cáo                   | 20/12 – 31/12/2026 | Báo cáo hoàn chỉnh, slide báo cáo, link GitHub                                                                                                         |

## 1.2. Tổng quan về phân tích biến động mã nguồn

Các nghiên cứu về dự đoán lỗi phần mềm (software defect prediction) đã đề xuất nhiều độ đo dựa trên lịch sử thay đổi mã nguồn. Mục này trình bày các độ đo được sử dụng trong đồ án và các khái niệm liên quan.

### 1.2.1. Code Churn tuyệt đối và tương đối

Code Churn tuyệt đối là tổng số dòng mã được thêm hoặc xóa khỏi một tệp trong một khoảng thời gian. Độ đo này dễ tính thông qua công cụ diff của Git nhưng thiếu ngữ cảnh về kích thước tệp: thay đổi 100 dòng trên tệp 200 dòng là biến động cốt lõi, trong khi cùng mức thay đổi trên tệp 20.000 dòng có thể chỉ là bản vá nhỏ. Nagappan và Ball (Microsoft Research, 2005) đề xuất các độ đo tương đối và cho thấy chúng dự đoán mật độ lỗi tốt hơn giá trị tuyệt đối \[10\].

Trong đồ án, với mỗi tệp trong một tuần, Code Churn được tính như sau:

$$
C_{\text{tuyệt đối}} = N_{\text{thêm}} + N_{\text{xóa}} \tag{1.1}
$$

$$
C_{\text{tương đối}} = \frac{N_{\text{thêm}} + N_{\text{xóa}}}{L_{\text{sau}}} \tag{1.2}
$$

Trong đó $N_{\text{thêm}}$, $N_{\text{xóa}}$ lần lượt là số dòng được thêm và xóa của tệp trong tuần, $L_{\text{sau}}$ là số dòng của tệp sau commit cuối của tuần (`churn_rel` giữ `NULL` khi $L_{\text{sau}} \le 0$ hoặc `NULL`). Ngoài ra, hệ thống tính tỷ lệ xóa mã `delete_ratio` (tổng số dòng xóa chia cho Code Churn tuyệt đối trong tuần, miền $[0, 1]$, giữ `NULL` khi $C_{\text{tuyệt đối}} = 0$) và tần suất churn (số lần tệp bị chỉnh sửa trong tuần). Các tệp bị chỉnh sửa lặp đi lặp lại thường có thiết kế kém, độ ổn định thấp và mật độ lỗi cao. Số dòng của tệp được ước lượng bằng cách cộng dồn (thêm trừ xóa) theo chuỗi first-parent; cách này nhanh nhưng có sai số khi tệp bị đổi tên hoặc gộp, sai số được đối chiếu trên repository nhỏ (xem mục 4.1).

### 1.2.2. Entropy của sự thay đổi mã nguồn

Hassan (2009) áp dụng Entropy Shannon \[12\] để định lượng độ phức tạp của quá trình thay đổi mã nguồn \[6\]. Luận điểm là một chuỗi thay đổi phân tán trên hàng trăm tệp gây nhầm lẫn và khó kiểm soát hơn nhiều so với cùng khối lượng thay đổi tập trung ở một vài tệp. Giả sử trong một tuần của một repository có $n$ tệp bị sửa đổi, $c_i$ là churn của tệp $i$. Tỷ lệ của tệp $i$ và Entropy Shannon được xác định bởi:

$$
p_i = \frac{c_i}{\sum_{j=1}^{n} c_j} \tag{1.3}
$$

$$
H = -\sum_{i=1}^{n} p_i \log_2 p_i \tag{1.4}
$$

Entropy đạt giá trị nhỏ nhất (0 bit) khi toàn bộ thay đổi tập trung vào đúng một tệp, phản ánh quá trình phát triển có chủ đích và cấu trúc module hóa tốt. Entropy đạt giá trị lớn nhất ($\log_2 n$) khi thay đổi phân bố đều trên tất cả các tệp, là dấu hiệu cảnh báo các hiệu ứng phụ của việc sửa mã lan rộng và rủi ro phát sinh lỗi cao. Để so sánh giữa các tuần và các repository có số tệp khác nhau, đồ án sử dụng Entropy chuẩn hóa (đưa về đoạn \[0, 1\]); tuần chỉ có một tệp thay đổi được gán giá trị 0:

$$
\widetilde{H} = \frac{H}{\log_2 n} \tag{1.5}
$$

Chuỗi Entropy chuẩn hóa theo tuần của từng repository là một đầu ra của hệ thống. Với từng tệp, đóng góp $-p_i \log_2 p_i$ của tệp vào Entropy của tuần được dùng làm một đặc trưng của điểm rủi ro.

### 1.2.3. Self Churn và Interactive Churn

Meneely và Williams bổ sung yếu tố “xã hội – kỹ thuật” cho Code Churn \[8\]. Self Churn là việc lập trình viên sửa mã do chính mình viết trước đó; Interactive Churn là việc sửa mã do người khác viết. Các tệp có Interactive Churn cao thường là điểm nóng về rủi ro lỗ hổng bảo mật do thiếu giao tiếp giữa các thành viên. Để tính độ đo này cần truy vết tác giả ban đầu của từng dòng bị sửa (tương tự git blame, kết hợp thuật toán SZZ \[13\]), khối lượng tính toán lớn. Vì vậy, độ đo này **không nằm trong phạm vi thực hiện** của đồ án mà được chừa sẵn cột churn_type trong lược đồ dữ liệu như một hướng mở rộng.

### 1.2.4. Mô hình xếp hạng rủi ro và nhãn kiểm chứng

Để xếp hạng tệp theo mức rủi ro, đồ án dùng hồi quy logistic (Spark MLlib \[2\]) ước lượng xác suất tệp có lỗi ở giai đoạn sau:

$$
P(y = 1 \mid x) = \frac{1}{1 + e^{-(\beta_0 + \beta_1 x_1 + \cdots + \beta_k x_k)}} \tag{1.6}
$$

Các đặc trưng $x_1, \ldots, x_k$ gồm Churn tương đối, tần suất churn, đóng góp vào Entropy, số tác giả và tần suất sửa lỗi gần đây; mỗi đặc trưng được đổi thành hạng phần trăm (`percent_rank`) trong từng cặp `(repo, week_start)` để repository lớn không lấn át repository nhỏ và tránh rò rỉ phân phối tương lai. Các hệ số $\beta$ do dữ liệu quyết định, không đặt tay. Đây là mô hình duy nhất, không tinh chỉnh siêu tham số, và luôn được so sánh với baseline là Churn tuyệt đối.

Nhãn kiểm chứng là nhãn thay thế (proxy): một tệp được coi là “có lỗi” nếu bị chạm bởi commit được phân loại là commit sửa lỗi. Việc xác định `is_bugfix` là quá trình xử lý nội dung commit message bằng pipeline NLP (Tokenizer, StopWordsRemover, HashingTF, IDF) và bộ phân loại Logistic Regression trong Spark ML. Từ khóa như `fix`, `bug` được dùng để tạo nhãn yếu ban đầu; kết quả cần được đối chiếu với một tập commit gán nhãn thủ công (dự kiến khoảng 200 commit) để đánh giá chất lượng. Vì nhãn proxy vẫn có thể nhiễu, kết quả được diễn giải là xếp hạng rủi ro chứ không phải dự đoán lỗi chắc chắn. Đặc trưng của một tuần chỉ được tính từ dữ liệu có trước thời điểm dự báo; nhãn kiểm chứng được xác định ở giai đoạn tương lai theo quy tắc chia thời gian, nhằm tránh rò rỉ thông tin.

### 1.2.5. Đặc trưng dữ liệu lớn của lịch sử thay đổi mã nguồn

Dữ liệu của đề tài thể hiện các đặc trưng của dữ liệu lớn như tóm tắt ở Bảng 1.2.

***Bảng 1.2. Đặc trưng dữ liệu lớn thể hiện trong đề tài***

| **Đặc trưng** | **Thể hiện trong đề tài**                                                                                                                                                     |
|---------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| Volume        | Ước tính từ vài trăm nghìn đến vài triệu bản ghi cấp tệp với 10–20 repository; dữ liệu sau phân tích được chuẩn hóa theo schema để phục vụ lưu trữ và trao đổi giữa hai dự án. |
| Velocity      | Commit mới được đẩy qua Kafka và xử lý bằng Spark Structured Streaming.                                                                                                       |
| Variety       | Metadata bán cấu trúc (JSON), commit message dạng văn bản và mã nguồn thuộc nhiều ngôn ngữ/loại tệp khác nhau. |
| Veracity      | Nhiễu từ tệp nhị phân, thay đổi khoảng trắng, merge commit, tệp sinh tự động (lockfile, vendor), tài khoản bot (ví dụ dependabot) và bản ghi trùng khi nạp lại hoặc phát lại. |
| Value         | Bảng xếp hạng rủi ro của tệp và chuỗi Entropy theo thời gian.                                                                                                                 |

## 1.3. Một số ứng dụng tương tự

Mục này khảo sát một số công cụ có chức năng gần với đề tài nhằm xác định điểm khác biệt.

***Bảng 1.3. So sánh một số công cụ tương tự***

| **Công cụ**                                           | **Chức năng chính**                                                            | **Ưu điểm**                                    | **Hạn chế so với đề tài**                                               |
|-------------------------------------------------------|--------------------------------------------------------------------------------|------------------------------------------------|-------------------------------------------------------------------------|
| GitHub Insights (Pulse, Contributors, Code frequency) | Thống kê commit, người đóng góp, dòng thêm/xóa theo thời gian ngay trên GitHub | Có sẵn, không cần cài đặt                      | Thiếu Entropy và xếp hạng rủi ro tệp.                                   |
| CodeScene                                             | Phân tích hành vi mã nguồn, điểm nóng (hotspot) từ lịch sử Git                 | Phân tích chuyên sâu, đánh giá rủi ro bảo trì. | Thương mại, chưa xác nhận hỗ trợ Entropy Hassan và Logistic Regression. |
| GitStats                                              | Sinh báo cáo thống kê tĩnh từ lịch sử Git                                      | Mã nguồn mở, dễ dùng                           | Chủ yếu báo cáo thống kê thiếu phân tích rủi ro                         |
| PyDriller                                             | Khai thác commit diff và tính Code Churn                                       | Mã nguồn mở dễ thích hợp có bộ lọc dữ liệu     | Không có dashboard, thiếu Entropy và mô hình dự báo lỗi                 |

Nhìn chung, các công cụ hiện có thường chỉ cung cấp thống kê đơn giản về hoạt động repository (số commit, số người đóng góp) hoặc là các nghiên cứu học thuật rời rạc, chưa được đóng gói thành ứng dụng web theo dõi các độ đo trên gần thời gian thực. Đề tài tích hợp các độ đo đã được kiểm chứng vào một hệ thống hoàn chỉnh có kiến trúc hướng sự kiện, có dashboard trực quan và được đặc tả để thuận tiện bảo trì, mở rộng.

## 1.4. Công nghệ sử dụng

### 1.4.1. Tóm tắt các công nghệ sử dụng

Các công nghệ và công cụ được sử dụng trong đề tài được tổng hợp ở Bảng 1.4.

***Bảng 1.4. Tổng hợp công nghệ sử dụng***

| **STT** | **Nhóm công nghệ** | **Công nghệ / thư viện**          | **Ứng dụng trong sản phẩm**                                 |
|---------|--------------------|-----------------------------------|-------------------------------------------------------------|
| 1       | Front-end          | React, TypeScript                 | Xây dựng dashboard (ứng dụng trang đơn)                     |
| 2       | Front-end          | Recharts                          | Vẽ biểu đồ Entropy, Churn, commit; bảng xếp hạng            |
| 3       | Back-end           | Python, FastAPI                   | API đọc dữ liệu từ ClickHouse                               |
| 4       | Thu thập dữ liệu   | Git, Rust (`churn-parser`), Python             | Clone/fetch, trích xuất raw log, phân tích Parquet, khôi phục LOC và làm sạch |
| 5       | Xử lý dữ liệu lớn  | Apache Kafka (KRaft)                           | Trung chuyển luồng sự kiện mã nguồn                                         |
| 6       | Xử lý dữ liệu lớn  | Apache Spark (Structured Streaming & Batch)    | Tiêu thụ Kafka nạp ClickHouse idempotent; tính Churn, Entropy theo phạm vi tuần |
| 7       | Học máy            | Spark MLlib                                    | NLP phân loại `is_bugfix` và hồi quy logistic xếp hạng rủi ro               |
| 8       | Cơ sở dữ liệu      | ClickHouse                                     | Lớp phục vụ truy vấn OLAP                                                   |
| 9       | Công cụ hỗ trợ     | Docker Compose                                 | Đóng gói hạ tầng `core` (Kafka, ClickHouse); Spark, API, Frontend chạy local |
| 10      | Công cụ hỗ trợ     | Git/GitHub, Markdown                           | Quản lý mã nguồn và tài liệu                                                |

### 1.4.2. Công nghệ phát triển phía Front-end

React \[9\] là thư viện JavaScript xây dựng giao diện theo mô hình component. Dashboard được viết bằng TypeScript dưới dạng ứng dụng trang đơn (SPA), dùng thư viện Recharts để vẽ biểu đồ Entropy, Code Churn theo tuần, hoạt động commit và hiển thị bảng xếp hạng rủi ro. Dữ liệu được lấy từ API bằng cách thăm dò định kỳ (polling) để đạt hiệu ứng gần thời gian thực; WebSocket là hướng mở rộng.

### 1.4.3. Công nghệ phát triển phía Back-end và thu thập dữ liệu

FastAPI \[11\] là framework Python hỗ trợ lập trình bất đồng bộ và tự sinh tài liệu OpenAPI; được dùng cho lớp API đọc dữ liệu. Dịch vụ thu thập dùng Python điều phối các lệnh `git` (`git clone`, `git fetch`, `git log --numstat -z` \[5\]) theo cơ chế bare mirror, kết hợp bộ phân tích viết bằng Rust (`churn-parser`) xuất Parquet tốc độ cao và bước chuẩn hóa PySpark (`ingestion/normalization`) khôi phục `loc_after` theo chuỗi first-parent trước khi lọc nhiễu và phát lên Kafka. Việc dùng Git cục bộ thay cho GitHub API giúp tránh phụ thuộc giới hạn tốc độ truy cập (rate limit) của GitHub.

### 1.4.4. Công nghệ xử lý dữ liệu lớn

**Apache Kafka** \[1\] là message broker phân tán, được chạy ở chế độ KRaft (không cần Zookeeper). Topic `commits.raw` chứa dữ liệu lịch sử phát lại và commit mới; mỗi thông điệp là bản ghi JSON gồm hai loại sự kiện (`commit` và `file_change`) có đánh số phiên bản lược đồ (`schema_version`).

**Apache Spark** \[3\] đảm nhiệm cả xử lý luồng và xử lý lô: `Spark Structured Streaming` tiêu thụ topic `commits.raw`, khử trùng lặp và nạp idempotent vào bảng `file_changes` trong ClickHouse (`append_new`); việc tính và cập nhật lại Code Churn, Entropy theo phạm vi `(repo, week_start)` bị ảnh hưởng (bao gồm sự kiện đến muộn) được thực hiện qua tác vụ Spark batch/scoped (`processing/metrics_job`, cơ chế `replace_scope`), kết hợp công cụ đồng bộ Parquet `tools/ch_sync` cho các lượt nạp lô.

Với xử lý có trạng thái dài hạn, khi số tệp và số cửa sổ lớn, bộ nhớ heap có thể tăng cao, Garbage Collection kéo dài và Spark Executor có thể bị sập do OOM. RocksDB State Store lưu trạng thái ngoài heap và tràn xuống đĩa cục bộ khi vượt giới hạn bộ nhớ; cấu hình được chuẩn bị sẵn làm phương án dự phòng nếu mở rộng sang stateful streaming liên tục.

### 1.4.5. Hệ quản trị cơ sở dữ liệu ClickHouse

ClickHouse \[4\] là hệ quản trị cơ sở dữ liệu phân tích dạng cột (OLAP), nén dữ liệu tốt và thực thi truy vấn theo cơ chế vector hóa, phù hợp dữ liệu chuỗi thời gian. Trong đồ án CNPM 1, ClickHouse là hệ quản trị lưu trữ và phục vụ truy vấn phân tích; Spark ghi kết quả xử lý vào ClickHouse theo schema đã thống nhất. Lược đồ gồm các bảng ReplacingMergeTree và Materialized View phục vụ tổng hợp theo ngày. ReplacingMergeTree chỉ hợp nhất phiên bản trùng trong quá trình merge nền; truy vấn cần FINAL hoặc argMax khi phải đọc phiên bản mới nhất. Materialized View xử lý dữ liệu tại thời điểm INSERT, do đó cơ chế cập nhật lại phải được thiết kế để tránh cộng lặp các phép tổng hợp.

### 1.4.6. Học máy với Spark MLlib

Spark MLlib \[2\] cung cấp các transformer xử lý văn bản và mô hình hồi quy logistic. Pipeline NLP được dùng để phân loại commit message thành `is_bugfix`; một mô hình hồi quy logistic khác được dùng để xếp hạng rủi ro tệp theo tuần. Hai bài toán có mục tiêu và dữ liệu đầu vào khác nhau, cần quản lý và đánh giá riêng. Mô hình xếp hạng rủi ro được huấn luyện trên giai đoạn trước, đánh giá trên giai đoạn sau và so sánh với baseline Churn tuyệt đối.

### 1.4.7. Các công cụ hỗ trợ

Docker Compose được dùng để dựng hạ tầng lõi (`profile core`: Kafka KRaft, ClickHouse) nhằm giảm tải bộ nhớ trên máy cá nhân; các thành phần Spark, FastAPI và React chạy trực tiếp trên host (profile `streaming` và đóng gói toàn bộ dịch vụ thuộc hướng mở rộng). Git/GitHub dùng để quản lý mã nguồn; tài liệu viết bằng Markdown và lưu cùng mã nguồn trong Git để theo dõi lịch sử thay đổi yêu cầu.

# CHƯƠNG 2: ĐẶC TẢ YÊU CẦU VÀ PHÂN TÍCH – THIẾT KẾ HỆ THỐNG

Chương này xác định người dùng và yêu cầu của hệ thống, đặc tả chi tiết các yêu cầu chức năng, phi chức năng kèm Ma trận truy xuất yêu cầu (RTM) theo tinh thần chuẩn IEEE 830 \[7\], sau đó trình bày kiến trúc, thiết kế cơ sở dữ liệu, hành vi hệ thống và giao diện.

## 2.1. Yêu cầu người dùng

### 2.1.1. Khảo sát các bên liên quan

Đồ án không thực hiện khảo sát trực tiếp (phỏng vấn, bảng hỏi) với người dùng cuối. Nhu cầu của người dùng được xác định từ các nghiên cứu về độ đo biến động mã nguồn \[6\], \[8\], \[10\] và từ khảo sát các công cụ tương tự ở mục 1.3.

### 2.1.2. Xác định người dùng hệ thống

***Bảng 2.1. Các loại người dùng của hệ thống***

| **Người dùng**     | **Mô tả**                                                                                        |
|--------------------|--------------------------------------------------------------------------------------------------|
| Nhà phát triển     | Theo dõi các tệp có rủi ro cao và mức độ phân tán của thay đổi để ưu tiên review, kiểm thử.      |
| Quản lý dự án      | Theo dõi hoạt động commit theo tuần, theo tác giả và xu hướng biến động mã nguồn của repository. |
| Chuyên gia bảo mật | Xác định các khu vực mã nguồn biến động mạnh để ưu tiên rà soát lỗ hổng.                         |
| Quản trị hệ thống  | Cấu hình danh sách repository, chạy thu thập, huấn luyện mô hình và giám sát pipeline.           |

### 2.1.3. Mô tả yêu cầu người dùng

Các yêu cầu người dùng được mô tả dưới dạng user story và đánh mã US-xx ở Bảng 2.2.

***Bảng 2.2. Danh sách yêu cầu người dùng (user story)***

| **Mã** | **Người dùng**     | **Mô tả (Tôi muốn … để …)**                                                           | **Use case** |
|--------|--------------------|---------------------------------------------------------------------------------------|--------------|
| US-01  | Nhà phát triển     | Xem bảng xếp hạng rủi ro của tệp theo tuần để ưu tiên review và kiểm thử.             | UC-01        |
| US-02  | Quản lý dự án      | Xem chuỗi Entropy theo tuần để phát hiện giai đoạn thay đổi phân tán.                 | UC-02        |
| US-03  | Quản lý dự án      | Xem Code Churn theo tuần để đánh giá mức biến động mã nguồn.                          | UC-03        |
| US-04  | Quản lý dự án      | Xem hoạt động commit theo tuần và theo tác giả để nắm mức đóng góp.                   | UC-04        |
| US-05  | Chuyên gia bảo mật | Lọc dữ liệu theo repository và khoảng thời gian để tập trung vào phạm vi cần rà soát. | UC-05        |
| US-06  | Quản trị hệ thống  | Cấu hình danh sách repository cần theo dõi.                                           | UC-06        |
| US-07  | Quản trị hệ thống  | Thu thập lịch sử và cập nhật commit mới để dữ liệu luôn mới.                          | UC-07        |
| US-08  | Quản trị hệ thống  | Huấn luyện mô hình xếp hạng rủi ro và so với baseline để kiểm chứng giá trị.          | UC-08        |
| US-09  | Quản trị hệ thống  | Giám sát tình trạng pipeline để phát hiện sự cố sớm.                                  | UC-09        |

### 2.1.4. Biểu đồ ca sử dụng tổng quan

Hình 2.1 thể hiện các use case của hệ thống. Ba nhóm người dùng đầu cùng sử dụng các chức năng xem và lọc dữ liệu (UC-01 đến UC-05); quản trị hệ thống thực hiện các chức năng vận hành (UC-06 đến UC-09). Danh sách use case khớp với user story ở Bảng 2.2 và yêu cầu chức năng ở mục 2.2.1.

```mermaid
flowchart LR
    ND(["Nhà phát triển"])
    QL(["Quản lý dự án"])
    CG(["Chuyên gia bảo mật"])
    QT(["Quản trị hệ thống"])
    subgraph SYS["Hệ thống phân tích biến động mã nguồn"]
        direction TB
        UC01(["UC-01 Xem bảng xếp hạng rủi ro của tệp"])
        UC02(["UC-02 Xem chuỗi Entropy theo tuần"])
        UC03(["UC-03 Xem Code Churn theo tuần"])
        UC04(["UC-04 Xem hoạt động commit theo tuần và theo tác giả"])
        UC05(["UC-05 Lọc theo repository và khoảng thời gian"])
        UC06(["UC-06 Cấu hình danh sách repository theo dõi"])
        UC07(["UC-07 Thu thập lịch sử và cập nhật commit mới"])
        UC08(["UC-08 Huấn luyện mô hình xếp hạng rủi ro"])
        UC09(["UC-09 Giám sát tình trạng pipeline"])
    end
    ND --- UC01
    ND --- UC02
    ND --- UC03
    ND --- UC04
    ND --- UC05
    QL --- UC01
    QL --- UC02
    QL --- UC03
    QL --- UC04
    QL --- UC05
    CG --- UC01
    CG --- UC02
    CG --- UC03
    CG --- UC04
    CG --- UC05
    QT --- UC06
    QT --- UC07
    QT --- UC08
    QT --- UC09
```

***Hình 2.1. Biểu đồ use case tổng quan***

## 2.2. Đặc tả yêu cầu hệ thống

### 2.2.1. Yêu cầu chức năng

***Bảng 2.3. Danh sách yêu cầu chức năng***

| **Mã** | **Tên yêu cầu**       | **Mô tả**                                                                                                                                                                                                                                                              | **Ưu tiên** | **Use case**           |
|--------|-----------------------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|-------------|------------------------|
| FR-01  | Cấu hình repository   | Đọc danh sách repository từ tệp cấu hình và chuẩn hóa `repo_id` dạng `owner_name` từ `clone_url`.                                                                                                                                                                       | Cao         | UC-06                  |
| FR-02  | Thu thập lịch sử      | Clone bare mirror repository và trích xuất thay đổi theo tệp của từng commit (`git log --numstat -z`, bộ phân tích Rust `churn-parser` và khôi phục `loc_after` theo chuỗi first-parent).                                                                               | Cao         | UC-07                  |
| FR-03  | Cập nhật commit mới   | Chạy `git fetch` định kỳ, chỉ trích xuất và chuẩn hóa các commit chưa có (delta).                                                                                                                                                                                      | Cao         | UC-07                  |
| FR-04  | Làm sạch dữ liệu      | Loại tệp nhị phân, dòng `0/0`, merge commit, tệp sinh tự động (lockfile, vendor, node_modules, dist), tài khoản bot (phần phát hiện thay đổi chỉ khoảng trắng và gộp tệp đổi tên được hoãn sang giai đoạn mở rộng).                                                      | Cao         | UC-07                  |
| FR-05  | Đẩy dữ liệu vào Kafka | Đóng gói dữ liệu chuẩn hóa thành hai loại thông điệp JSON (`commit` và `file_change`) có `schema_version`, gửi vào topic `commits.raw`.                                                                                                                                | Cao         | UC-07                  |
| FR-06  | Khử trùng lặp         | Spark loại bản ghi trùng theo khóa (repo, commit_hash, file_path); luồng ghi vào ClickHouse phải kiểm soát việc ghi lặp, không dựa riêng vào ReplacingMergeTree. | Cao         | UC-07                  |
| FR-07  | Tính Code Churn       | Tính Churn tuyệt đối, Churn tương đối, tỷ lệ xóa mã và tần suất churn theo (repo, tệp, tuần).                                                                                                                                                                          | Cao         | UC-03                  |
| FR-08  | Tính Entropy          | Tính Entropy chuẩn hóa theo (repo, tuần); tuần chỉ có một tệp thay đổi được gán 0.                                                                                                                                                                                     | Cao         | UC-02                  |
| FR-09  | Xếp hạng rủi ro       | Huấn luyện hồi quy logistic, chấm điểm rủi ro cho tệp theo tuần và so với baseline Churn tuyệt đối.                                                                                                                                                                    | Cao         | UC-01, UC-08           |
| FR-10  | Cập nhật gia tăng     | Khi có commit mới chỉ tính lại các (repo, tệp, tuần) bị ảnh hưởng và ghi bản ghi mới thay bản cũ.                                                                                                                                                                      | Cao         | UC-07                  |
| FR-11  | Lưu trữ phân tích     | Lưu bản ghi cấp tệp và kết quả tính toán trong ClickHouse, kèm Materialized View tổng hợp theo ngày.                                                                                                                                                                   | Cao         | UC-01 đến UC-04        |
| FR-12  | API đọc dữ liệu       | Cung cấp 7 endpoint `GET` chỉ đọc: `/repositories`, `/risk-ranking`, `/entropy`, `/churn-weekly`, `/commits-weekly`, `/authors`, `/health`.                                                                                                                            | Cao         | UC-01 đến UC-04, UC-09 |
| FR-13  | Dashboard             | Hiển thị biểu đồ Entropy, Code Churn theo tuần, hoạt động commit theo tuần và theo tác giả, bảng xếp hạng rủi ro; làm mới định kỳ.                                                                                                                                     | Cao         | UC-01 đến UC-04        |
| FR-14  | Lọc dữ liệu           | Chọn repository và khoảng thời gian để lọc dữ liệu hiển thị.                                                                                                                                                                                                           | Trung bình  | UC-05                  |
| FR-15  | Giám sát pipeline     | Cung cấp tình trạng pipeline (thời điểm cập nhật cuối, số bản ghi) qua /health.                                                                                                                                                                                        | Trung bình  | UC-09                  |

Ba use case tiêu biểu được đặc tả chi tiết dưới đây (Bảng 2.4 đến 2.6). Các use case còn lại có luồng đơn giản, được thể hiện qua user story (Bảng 2.2) và yêu cầu chức năng (Bảng 2.3).

***Bảng 2.4. Đặc tả use case UC-01 – Xem bảng xếp hạng rủi ro của tệp***

<table>
<colgroup>
<col style="width: 26%" />
<col style="width: 73%" />
</colgroup>
<thead>
<tr class="header">
<th><strong>Mục</strong></th>
<th><strong>Nội dung</strong></th>
</tr>
<tr class="odd">
<th>Tác nhân</th>
<th>Nhà phát triển, Quản lý dự án, Chuyên gia bảo mật</th>
</tr>
<tr class="header">
<th>Tiền điều kiện</th>
<th>Pipeline đã có kết quả điểm rủi ro cho repository được chọn.</th>
</tr>
<tr class="odd">
<th>Luồng chính</th>
<th><p>1. Người dùng chọn repository và tuần (UC-05).</p>
<p>2. Dashboard gọi GET /risk-ranking với repo và tuần.</p>
<p>3. API đọc kết quả từ ClickHouse (dùng FINAL hoặc argMax).</p>
<p>4. Dashboard hiển thị bảng: hạng, đường dẫn tệp, điểm rủi ro, Churn tương đối, số tác giả.</p></th>
</tr>
<tr class="header">
<th>Luồng thay thế</th>
<th><p>3a. Không có dữ liệu cho repo/tuần: hiển thị thông báo “chưa có dữ liệu”.</p>
<p>3b. API lỗi: hiển thị thông báo lỗi và cho phép thử lại.</p></th>
</tr>
<tr class="odd">
<th>Hậu điều kiện</th>
<th>Không thay đổi dữ liệu hệ thống (chỉ đọc).</th>
</tr>
<tr class="header">
<th>Yêu cầu liên quan</th>
<th>FR-09, FR-11, FR-12, FR-13, FR-14; NFR-01</th>
</tr>
</thead>
<tbody>
</tbody>
</table>

***Bảng 2.5. Đặc tả use case UC-02 – Xem chuỗi Entropy theo tuần***

<table>
<colgroup>
<col style="width: 26%" />
<col style="width: 73%" />
</colgroup>
<thead>
<tr class="header">
<th><strong>Mục</strong></th>
<th><strong>Nội dung</strong></th>
</tr>
<tr class="odd">
<th>Tác nhân</th>
<th>Quản lý dự án, Nhà phát triển, Chuyên gia bảo mật</th>
</tr>
<tr class="header">
<th>Tiền điều kiện</th>
<th>Pipeline đã tính Entropy chuẩn hóa cho repository được chọn.</th>
</tr>
<tr class="odd">
<th>Luồng chính</th>
<th><p>1. Người dùng chọn repository và khoảng thời gian.</p>
<p>2. Dashboard gọi GET /entropy.</p>
<p>3. API trả về chuỗi (tuần, Entropy chuẩn hóa).</p>
<p>4. Dashboard vẽ biểu đồ đường.</p></th>
</tr>
<tr class="header">
<th>Luồng thay thế</th>
<th>Không có dữ liệu: hiển thị thông báo; tuần chỉ có một tệp thay đổi hiển thị giá trị 0.</th>
</tr>
<tr class="odd">
<th>Yêu cầu liên quan</th>
<th>FR-08, FR-12, FR-13, FR-14; NFR-01</th>
</tr>
</thead>
<tbody>
</tbody>
</table>

***Bảng 2.6. Đặc tả use case UC-07 – Thu thập lịch sử và cập nhật commit mới***

<table>
<colgroup>
<col style="width: 26%" />
<col style="width: 73%" />
</colgroup>
<thead>
<tr class="header">
<th><strong>Mục</strong></th>
<th><strong>Nội dung</strong></th>
</tr>
<tr class="odd">
<th>Tác nhân</th>
<th>Quản trị hệ thống (hoặc tiến trình chạy định kỳ)</th>
</tr>
<tr class="header">
<th>Tiền điều kiện</th>
<th>Hạ tầng (Kafka, Spark, ClickHouse) đang chạy; danh sách repository đã được cấu hình (UC-06).</th>
</tr>
<tr class="odd">
<th>Luồng chính</th>
<th><p>1. Lần đầu: git clone và trích xuất toàn bộ lịch sử; các lần sau: git fetch.</p>
<p>2. Trích xuất thay đổi theo tệp, lọc nhiễu (FR-04).</p>
<p>3. Gửi từng bản ghi JSON vào Kafka (FR-05).</p>
<p>4. Spark khử trùng lặp, tính lại độ đo cho các (repo, tệp, tuần) bị ảnh hưởng (FR-06, FR-07, FR-08, FR-10).</p>
<p>5. Ghi kết quả vào ClickHouse (FR-11).</p></th>
</tr>
<tr class="header">
<th>Luồng thay thế</th>
<th><p>1a. Không có commit mới: chờ chu kỳ tiếp theo.</p>
<p>3a. Phát lại hoặc xử lý lại cùng dữ liệu: Spark loại bản ghi trùng; luồng ghi ClickHouse phải áp dụng chính sách idempotency để không tạo bản ghi logic trùng hoặc cộng lặp Materialized View.</p>
</tr>
<tr class="odd">
<th>Hậu điều kiện</th>
<th>Dữ liệu phân tích được lưu trong ClickHouse và phục vụ truy vấn của hệ thống; cấu trúc dữ liệu cơ bản tuân theo hợp đồng dữ liệu chung.</th>
</tr>
<tr class="header">
<th>Yêu cầu liên quan</th>
<th>FR-02 đến FR-08, FR-10, FR-11; NFR-02, NFR-04, NFR-06</th>
</tr>
</thead>
<tbody>
</tbody>
</table>

### 2.2.2. Yêu cầu phi chức năng

Các ngưỡng định lượng dưới đây là đề xuất ban đầu và được chốt sau khi đo thử trên dữ liệu thực tế.

***Bảng 2.7. Danh sách yêu cầu phi chức năng***

| **Mã** | **Nhóm**           | **Mô tả yêu cầu**                                                                                                                 |
|--------|--------------------|-----------------------------------------------------------------------------------------------------------------------------------|
| NFR-01 | Hiệu năng truy vấn | Thời gian phản hồi truy vấn dashboard (`p95`) dưới 100 ms trên dữ liệu đã tổng hợp trước.                                         |
| NFR-02 | Độ trễ cập nhật    | Độ trễ từ lúc commit vào Kafka đến lúc truy vấn được trong ClickHouse dưới 5 phút.                                                |
| NFR-03 | Thời gian xử lý    | Một lần chạy đầy đủ trên tập dữ liệu mục tiêu dưới khoảng 30 phút.                                                                |
| NFR-04 | Độ ổn định         | Pipeline hoạt động liên tục, không gặp lỗi tràn bộ nhớ (OOM).                                                                     |
| NFR-05 | Tính đúng          | Độ đo khớp với kết quả tính độc lập (tính tay hoặc script riêng) trên repository nhỏ.                                             |
| NFR-06 | Toàn vẹn dữ liệu   | Nạp lại hoặc phát lại không tạo bản ghi logic trùng và không cộng lặp dữ liệu tổng hợp; phải được bảo đảm bởi deduplication và cơ chế ghi idempotent vào ClickHouse. |
| NFR-07 | Giá trị xếp hạng   | Điểm rủi ro đạt precision@k cao hơn baseline Churn tuyệt đối, đánh giá bằng chia theo thời gian.                                  |
| NFR-08 | Bảo trì            | Mã nguồn chia mô-đun ingestion, processing, storage, api, deploy; lược đồ dữ liệu có đánh số phiên bản; API có tài liệu OpenAPI.  |
| NFR-09 | Triển khai         | Chạy được trên máy cá nhân hoặc máy chủ nhỏ bằng Docker Compose.                                                                  |
| NFR-10 | Mở rộng            | Khả năng mở rộng được chứng minh bằng thực nghiệm tăng dữ liệu và số lõi Spark; kết luận trên một máy có giới hạn và được ghi rõ. |
| NFR-11 | An toàn dữ liệu    | Chỉ dùng dữ liệu repository công khai; API chỉ cung cấp thao tác đọc.                                                             |

### 2.2.3. Ma trận truy xuất yêu cầu (RTM)

RTM liên kết mỗi yêu cầu với nguồn gốc (truy xuất ngược), mô-đun phụ trách và ca kiểm thử (truy xuất xuôi), bảo đảm không yêu cầu nào bị bỏ sót khi lập trình và kiểm thử. Các ca kiểm thử TC-xx được thiết kế ở mục 4.2.

***Bảng 2.8. Ma trận truy xuất yêu cầu (RTM)***

| **Yêu cầu**   | **Nguồn gốc (ngược)**  | **Mô tả ngắn**              | **Mô-đun**            | **Ca kiểm thử** |
|---------------|------------------------|-----------------------------|-----------------------|-----------------|
| FR-01         | US-06                  | Cấu hình repository         | ingestion             | TC-14           |
| FR-02, FR-05  | US-07                  | Thu thập lịch sử, gửi Kafka | ingestion             | TC-13           |
| FR-03, FR-10  | US-07; NFR-02          | Cập nhật gia tăng           | ingestion, processing | TC-05           |
| FR-04         | Đặc trưng Veracity     | Làm sạch dữ liệu            | ingestion             | TC-01           |
| FR-06, NFR-06 | Đặc trưng Veracity     | Khử trùng lặp               | processing, storage   | TC-02           |
| FR-07         | US-03; \[10\]          | Code Churn                  | processing            | TC-03           |
| FR-08         | US-02; \[6\]           | Entropy                     | processing            | TC-04           |
| FR-09, NFR-07 | US-01, US-08           | Xếp hạng rủi ro             | processing (MLlib)    | TC-06           |
| FR-11         | US-01 đến US-04        | Lưu trữ ClickHouse          | storage               | TC-02, TC-10    |
| FR-12, FR-15  | US-01 đến US-04, US-09 | API đọc dữ liệu             | api                   | TC-07, TC-08    |
| FR-13, FR-14  | US-01 đến US-05        | Dashboard và bộ lọc         | frontend              | TC-09           |
| NFR-01        | Chỉ tiêu hiệu năng     | Truy vấn p95 dưới 100 ms    | storage, api          | TC-10           |
| NFR-02        | Chỉ tiêu hiệu năng     | Độ trễ dưới 5 phút          | toàn pipeline         | TC-11           |
| NFR-03        | Chỉ tiêu hiệu năng     | Chạy đầy đủ dưới ~30 phút   | processing            | Bảng 4.4        |
| NFR-04        | Chỉ tiêu hiệu năng     | Không lỗi OOM               | processing            | TC-12           |
| NFR-05        | Tính đúng độ đo        | Khớp tính độc lập           | processing            | TC-03, TC-04    |
| NFR-08        | Bảo trì                | Chia mô-đun, versioning, OpenAPI | toàn hệ thống    | TC-08, Bảng 3.2 |
| NFR-09        | Triển khai             | Chạy qua Docker Compose     | deploy                | §3.3, §5.1 (`core`) |
| NFR-10        | Mở rộng                | Mở rộng dữ liệu & số lõi    | processing            | Bảng 4.4        |
| NFR-11        | An toàn dữ liệu        | Repo công khai, API chỉ đọc | ingestion, api        | TC-08, TC-13    |

## 2.3. Kiến trúc hệ thống

### 2.3.1. Kiến trúc tổng quan

Hệ thống theo kiến trúc hướng sự kiện, gồm bốn tầng tương tác bất đồng bộ qua Kafka (Hình 2.2): (1) tầng thu thập: `ingestion` dùng `git log --numstat -z`, bộ phân tích Rust `churn-parser` và bước chuẩn hóa PySpark (`ingestion/normalization`) để tính `loc_after`, lọc nhiễu và đẩy sự kiện JSON (`commit`, `file_change`) lên Kafka; (2) tầng trung chuyển: Apache Kafka chạy KRaft với topic `commits.raw` chứa cả lịch sử phát lại và commit mới; (3) tầng tính toán (`processing`): Spark Structured Streaming (`processing/streaming`) khử trùng lặp và nạp idempotent vào bảng `file_changes`; tác vụ Spark batch/scoped (`processing/metrics_job`) tính Churn và Entropy theo `(repo, week_start)`; mô-đun Spark MLlib (`processing/ml`) phân loại nhãn `is_bugfix` (lưu Parquet trung gian tại `data/labels/commit_labels/`) và huấn luyện/chấm điểm rủi ro vào `file_week_risk`; kèm công cụ phụ trợ `tools/ch_sync` đồng bộ Parquet vào ClickHouse; (4) tầng lưu trữ và phục vụ: ClickHouse lưu 5 bảng phân tích, Materialized View và `_sync_ledger`, FastAPI cung cấp 7 endpoint chỉ đọc, React hiển thị dashboard. Việc tách tầng giúp thay thế từng thành phần mà không ảnh hưởng các thành phần khác.

```mermaid
flowchart TB
    subgraph L1["Tầng thu thập (Ingestion)"]
        R["Kho Git công khai<br/>(bare mirror cục bộ)"]
        ING["Ingestion (Python + Rust churn-parser + PySpark)<br/>git clone/fetch, trích xuất Parquet,<br/>khôi phục loc_after, làm sạch &amp; gửi Kafka"]
        R --> ING
    end
    subgraph L2["Tầng trung chuyển (Message Broker)"]
        KFK["Apache Kafka (KRaft) – topic commits.raw<br/>2 loại event: commit &amp; file_change"]
    end
    subgraph L3["Tầng tính toán (Processing)"]
        SSS["Spark Structured Streaming (STR-01)<br/>dropDuplicates, nạp idempotent file_changes"]
        MET["Spark Batch / Scoped (MET-01)<br/>tính Churn &amp; Entropy theo (repo, week_start)"]
        NLP["Spark MLlib – NLP (ML-01)<br/>nhãn is_bugfix → Parquet trung gian"]
        RISK["Spark MLlib – Risk Model (ML-02..04)<br/>hồi quy logistic xếp hạng tệp"]
        NLP --> RISK
    end
    subgraph L4["Lưu trữ và phục vụ truy vấn"]
        CH["ClickHouse<br/>5 bảng phân tích + MV + _sync_ledger"]
        API["API (FastAPI)<br/>7 endpoint GET chỉ đọc"]
        DASH["Dashboard (React)<br/>Entropy, Churn, commit, rủi ro &amp; /pipeline"]
        CH --> API --> DASH
    end
    ING --> KFK --> SSS --> CH
    CH --> MET --> CH
    CH --> RISK --> CH
```

***Hình 2.2. Kiến trúc tổng quan của hệ thống***

Các thành phần giao tiếp với nhau như Bảng 2.9.

***Bảng 2.9. Giao tiếp giữa các thành phần***

| **Từ**                              | **Đến**                    | **Cách giao tiếp**                                                                       |
|-------------------------------------|----------------------------|------------------------------------------------------------------------------------------|
| Ingestion (`KFK-01`)                | Kafka (`commits.raw`)      | Kafka producer (`acks=all`, idempotent), thông điệp JSON `commit` / `file_change`        |
| Kafka                               | Spark Streaming (`STR-01`) | Nguồn Kafka Structured Streaming, nạp `file_changes` qua `ClickHouseSink` (`append_new`) |
| ClickHouse / Parquet                | Spark (`MET-01`, `ML-04`)  | Đọc `file_changes` &amp; nhãn Parquet, ghi kết quả theo scope `(repo, week_start)` (`replace_scope`) |
| Parquet (`tools/ch_sync`)           | ClickHouse                 | Công cụ phụ trợ đồng bộ lô an toàn qua staging và `_sync_ledger`                         |
| FastAPI                             | ClickHouse                 | Truy vấn đọc qua `clickhouse-connect` (`LifoQueue` pool tại `127.0.0.1`)                 |
| Dashboard (React)                   | FastAPI                    | HTTP REST (`GET`), dữ liệu JSON, làm mới thủ công &amp; thăm dò `/health` mỗi 60 giây       |

### 2.3.2. Mô hình xử lý luồng và cập nhật theo phạm vi tuần

Trong giai đoạn đầu, hệ thống dự kiến để Spark Structured Streaming vừa đọc Kafka vừa giữ trạng thái tuần bằng watermark và RocksDB State Store. Khi hiện thực và tối ưu trên máy cá nhân 16 GB RAM, đồ án tách rõ hai trách nhiệm để tránh phình state và bảo đảm tính tái lập:

1. **Luồng `STR-01` (`processing/streaming`)**: Spark Structured Streaming đọc liên tục hoặc theo lô vi mô (`availableNow`) từ Kafka topic `commits.raw`, kiểm tra schema, đẩy bản ghi lỗi sang vùng cách ly (`quarantine`), `dropDuplicates` theo `(repo, commit_hash, file_path)` và nạp idempotent vào bảng `file_changes` trong ClickHouse.
2. **Tác vụ tính toán theo phạm vi tuần (`processing/metrics_job` và `processing/ml`)**: Việc tính Code Churn, Entropy chuẩn hóa (`MET-01`) và chấm điểm rủi ro (`ML-04`) chạy theo batch hoặc cập nhật giới hạn trên đúng các cặp `(repo, week_start)` bị ảnh hưởng (bao gồm dữ liệu đến muộn).

Cấu hình RocksDB State Store vẫn được giữ làm phương án dự phòng khi mở rộng sang stateful streaming dài hạn:

> spark.sql.streaming.stateStore.providerClass=
>
> org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider
>
> spark.sql.streaming.stateStore.rocksdb.blockSizeKB=64
>
> spark.sql.streaming.stateStore.rocksdb.blockCacheSizeMB=128

RocksDB lưu trạng thái nóng trong MemTable ngoài heap, khi đầy sẽ xả xuống đĩa dưới dạng các tệp SST. Các giá trị cấu hình trên là giá trị khởi đầu, được điều chỉnh theo số đo thực tế.

Vì máy phát triển chỉ có 16 GB RAM và phải chạy đồng thời Kafka, Spark và ClickHouse, các sự cố về bộ nhớ và độ trễ được dự liệu trước. Bảng 2.10 nêu các sự cố có thể gặp và phương án xử lý.

***Bảng 2.10. Sự cố có thể gặp và phương án xử lý***

| **Sự cố**                                   | **Dấu hiệu**                                                              | **Phương án xử lý**                                                                                                                                                        |
|---------------------------------------------|---------------------------------------------------------------------------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| Trạng thái Spark phình to                   | Executor bị sập (OOM), Garbage Collection kéo dài, độ trễ batch tăng      | Bật RocksDB State Store; thu hẹp watermark để giải phóng trạng thái sớm; tăng số partition; giảm số repository xử lý đồng thời                                             |
| Không đủ RAM khi chạy đồng thời các dịch vụ | Container bị dừng, hệ thống chậm                                          | Chạy theo profile (core trước, streaming sau); giới hạn bộ nhớ từng container; giảm số repository hoặc khoảng lịch sử; xử lý lịch sử cũ theo lô (batch) thay cho streaming |
| Kafka tồn đọng thông điệp                   | Độ trễ cập nhật vượt 5 phút                                               | Giảm tốc độ gửi của ingestion; tăng số partition; sau khi khởi động lại, xử lý tiếp từ vị trí đã lưu (checkpoint)                                                          |
| Thông điệp trùng lặp hoặc ghi lại           | Số bản ghi/tổng hợp tăng bất thường                                        | Deduplicate ở Spark; luồng ghi ClickHouse cần cơ chế idempotent hoặc chiến lược thay thế phạm vi dữ liệu; ReplacingMergeTree chỉ chọn phiên bản khi merge nền |
| Spark job dừng giữa chừng                   | Pipeline ngừng cập nhật                                                   | Khởi động lại từ checkpoint; phải kiểm tra khả năng ghi tiếp vào ClickHouse theo batch/phạm vi xác định để tránh nạp lặp, không mặc định ClickHouse tự bảo đảm exactly-once |
| Dữ liệu nhiễu làm sai độ đo                 | Một số tệp có Churn lớn bất thường (tệp sinh tự động, thay đổi hàng loạt) | Bổ sung quy tắc loại trừ vào bộ lọc và tính lại các tuần bị ảnh hưởng                                                                                                      |
| Truy vấn dashboard chậm hơn 100 ms          | p95 vượt ngưỡng                                                           | Truy vấn bảng tổng hợp trước; kiểm tra khóa sắp xếp; chỉ chọn các cột cần thiết; hạn chế dùng FINAL trên bảng lớn                                                          |
| Nhãn is_bugfix nhiễu làm mô hình kém        | Kết quả phân loại lệch so với tập kiểm tra thủ công                         | Đánh giá precision/recall/F1 trên tập gán nhãn thủ công; rà soát nhãn yếu và pipeline NLP; ghi nhận giới hạn của nhãn proxy |

### 2.3.3. Khử trùng lặp và kiểm soát tính idempotent khi cập nhật

Thông điệp Kafka có thể đến lặp do phát lại hoặc khởi động lại pipeline. Spark thực hiện `dropDuplicates` theo khóa `(repo, commit_hash, file_path)` trước khi ghi dữ liệu cấp tệp vào ClickHouse. `ReplacingMergeTree(updated_at)` là cơ chế chọn phiên bản mới nhất khi merge nền, không phải ràng buộc duy nhất tức thời và không thay thế deduplication ở Spark.

Ngoài ra, Materialized View `daily_activity_mv` chỉ chạy tại thời điểm `INSERT` vào `file_changes`: số commit dùng `uniqExactState` nên nạp lặp không làm sai, nhưng tổng số dòng thêm/xóa (`SimpleAggregateFunction(sum)`) sẽ bị cộng lặp nếu chèn lại bản ghi đã tồn tại. Do đó `storage/clickhouse/sink` triển khai cơ chế ghi idempotent theo hai lớp kèm sổ cái `_sync_ledger`:

- Với `file_changes` (`STR-01`, `tools/ch_sync`): dùng chế độ `append_new` thực hiện `LEFT ANTI JOIN` qua bảng tạm `*_staging` để chỉ chèn các khóa `(repo, commit_hash, file_path)` chưa từng tồn tại, bảo đảm `daily_activity_mv` không cộng lặp.
- Với `file_week_metrics`, `repo_week_entropy`, `file_week_risk` (`MET-01`, `ML-04`, `tools/ch_sync`): dùng chế độ `replace_scope` thay thế nguyên tử các partition tháng bị ảnh hưởng thông qua bảng tạm `*_staging` và `ALTER TABLE ... REPLACE PARTITION`, kết hợp tính lại toàn bộ lịch sử `repo_week_entropy` của repository.

## 2.4. Thiết kế cơ sở dữ liệu

### 2.4.1. Lược đồ thông điệp Kafka và bảng dữ liệu thô

Một bản ghi tương ứng với một tệp bị thay đổi trong một commit; khóa của bản ghi là bộ ba (repo, commit_hash, file_path). Các độ đo Churn và Entropy đều tính theo tệp nên đơn vị này phù hợp hơn đơn vị commit. Các trường chính nêu ở Bảng 2.11; lược đồ có đánh số phiên bản và được tài liệu hóa.

***Bảng 2.11. Các trường của bản ghi cấp tệp (thông điệp Kafka và bảng file_changes)***

| **Trường**                                | **Ý nghĩa**                                                                                                           |
|-------------------------------------------|-----------------------------------------------------------------------------------------------------------------------|
| `repo`, `commit_hash`, `file_path`         | Khóa logic của một tệp trong một commit; `repo` chuẩn hóa dạng `owner_name`, `file_path` đã chuẩn hóa theo quy tắc ingestion |
| `committed_at`                             | Thời điểm commit trong Git (author date `%aI`); chuẩn hóa UTC và dùng xác định tuần                                   |
| `author_name`, `author_email`              | Tên hiển thị và định danh tác giả; dùng `author_email` để nhóm/đếm, không hiển thị email trên giao diện              |
| `added_lines`, `deleted_lines`             | Số dòng thêm và xóa sau khi áp dụng bộ lọc nhiễu; là số nguyên không âm (`UInt64`, tệp nhị phân giữ `NULL` ở parser và bị lọc trước Kafka) |
| `loc_after`                                | Ước lượng LOC sau commit (`Nullable(Int64)`); tính theo chuỗi first-parent tại `ingestion/normalization`, đi kèm cờ `loc_confident` ở Kafka |
| `is_bugfix`                                | `Nullable(UInt8)`; nhãn proxy do `ML-01` phân loại và xuất ra Parquet `data/labels/commit_labels/` (hiện giữ `NULL` trong `file_changes`) |
| `churn_type`                               | Dự phòng Self/Interactive Churn; để trống trong phạm vi đồ án                                                      |
| `schema_version`                           | Phiên bản schema của thông điệp Kafka                                                                               |
| `updated_at`                                | Thời điểm ghi/cập nhật; dùng `DateTime64(3)` theo UTC khi triển khai ClickHouse                                     |

### 2.4.2. Các bảng trong ClickHouse và quan hệ giữa chúng

Lược đồ ClickHouse gồm năm bảng phân tích (Hình 2.3, Bảng 2.12), nhận dữ liệu trực tiếp từ pipeline xử lý. Các khóa dưới đây là khóa logic/khóa sắp xếp `ORDER BY`, không phải khóa ngoại được ClickHouse cưỡng chế. `file_changes` dùng khóa `(repo, commit_hash, file_path)`; các bảng tổng hợp dùng khóa theo repository, tuần/ngày và tệp/tác giả tương ứng. Điểm rủi ro được tách sang `file_week_risk` để tách quyền ghi kết quả mô hình khỏi bảng đặc trưng `file_week_metrics`.

```mermaid
erDiagram
    file_changes {
        string repo PK
        string commit_hash PK
        string file_path PK
        datetime committed_at
        string author_name
        string author_email
        uint64 added_lines
        uint64 deleted_lines
        int64 loc_after
        uint8 is_bugfix
        string churn_type
        uint16 schema_version
        datetime64_3 updated_at
    }
    file_week_metrics {
        string repo PK
        date week_start PK
        string file_path PK
        uint64 churn_abs
        float64 churn_rel
        float64 delete_ratio
        uint32 churn_count
        uint32 n_authors
        float64 entropy_contrib
        datetime64_3 updated_at
    }
    file_week_risk {
        string repo PK
        date week_start PK
        string file_path PK
        float64 risk_score
        string model_version
        datetime64_3 updated_at
    }
    repo_week_entropy {
        string repo PK
        date week_start PK
        uint32 n_files
        uint64 total_churn
        float64 entropy_raw
        float64 entropy_norm
        datetime64_3 updated_at
    }
    daily_activity {
        string repo PK
        date day PK
        string author_email PK
        string author_name
        AggregateFunction commits
        SimpleAggregateFunction added
        SimpleAggregateFunction deleted
    }
    file_changes }o--|| file_week_metrics : "Spark tổng hợp theo (repo, tệp, tuần)"
    file_changes }o--|| daily_activity : "Materialized View theo ngày"
    file_week_metrics }o--|| repo_week_entropy : "theo (repo, tuần)"
    file_week_metrics ||--|| file_week_risk : "1–1 theo (repo, tệp, tuần)"
```

***Hình 2.3. Sơ đồ quan hệ giữa các bảng trong ClickHouse***

> *Chú thích:* PK trong sơ đồ biểu thị khóa logic/khóa sắp xếp (`ORDER BY`), không phải ràng buộc khóa chính/khóa ngoại được ClickHouse thực thi. `file_changes`: `(repo, commit_hash, file_path)`; `file_week_metrics` và `file_week_risk`: `(repo, week_start, file_path)`; `repo_week_entropy`: `(repo, week_start)`; `daily_activity`: `(repo, day, author_email)`. `ReplacingMergeTree(updated_at)` chọn phiên bản mới nhất khi merge nền, không bảo đảm loại trùng tức thời.

***Bảng 2.12. Vai trò của các bảng trong ClickHouse***

| **Bảng**          | **Engine**                                   | **Vai trò**                                                                                                |
|-------------------|----------------------------------------------|------------------------------------------------------------------------------------------------------------|
| file_changes      | ReplacingMergeTree(updated_at)               | Bản ghi thay đổi cấp tệp đã làm sạch; khóa `(repo, commit_hash, file_path)`, phân vùng tháng theo `committed_at` |
| file_week_metrics | ReplacingMergeTree(updated_at)               | Churn, delete ratio, churn count, số tác giả và entropy contribution theo `(repo, week_start, file_path)`   |
| file_week_risk    | ReplacingMergeTree(updated_at)               | `risk_score` và `model_version` theo `(repo, week_start, file_path)`                                        |
| repo_week_entropy | ReplacingMergeTree(updated_at)               | `n_files`, `total_churn`, `entropy_raw`, `entropy_norm` theo `(repo, week_start)`                          |
| daily_activity    | AggregatingMergeTree (qua Materialized View) | Hoạt động theo `(repo, day, author_email)` dùng `AggregateFunction(uniqExact, String)` cho `commits` và `SimpleAggregateFunction(sum, UInt64)` cho `added`/`deleted` |

Ngoài 5 bảng phân tích trên, `storage/clickhouse/init.sql` còn khởi tạo bảng nội bộ `_sync_ledger` (`MergeTree`) để theo dõi trạng thái batch idempotent (`batch_id`, `checksum`, `scope_hash`, `status`) và các bảng tạm `*_staging` phục vụ nạp `append_new` / `replace_scope`.

Quy ước schema đã chốt và hiện thực trong mã nguồn:

- `week_start` là ngày thứ Hai của tuần chứa `committed_at` (`toMonday`); thời gian lưu theo UTC (`DateTime64(3, 'UTC')`).
- `churn_rel` có thể đạt giá trị dương bất kỳ hoặc `NULL` khi `loc_after <= 0` hay `NULL`; `delete_ratio = sum(deleted_lines) / churn_abs` nằm trong đoạn `[0, 1]` (`NULL` khi `churn_abs = 0`); `entropy_norm` thuộc `[0, 1]` (`n_files = 0 -> NULL`, `n_files = 1 -> 0.0`); `risk_score` thuộc `[0, 1]`. `entropy_contrib` là thành phần Entropy ($-p_i \log_2 p_i$).
- `n_authors` đếm distinct `author_email`; `author_name` dùng `argMax` hoặc hiển thị theo ngày. Khóa logic `daily_activity` là `(repo, day, author_email)`.
- `repo_week_entropy.n_files` đếm số `file_path` khác nhau có `churn_abs > 0` tham gia phép tính; `total_churn` là tổng `churn_abs` của các tệp đó và luôn đồng bộ với `file_week_metrics`.
- `recent_bugfix_frequency` là đặc trưng được tính trong Spark MLlib (`ML-02`/`ML-04`) từ nhãn `data/labels/commit_labels/` (mặc định nếu thiếu thì `is_bugfix` trong `file_changes` là `NULL`), không thêm cột riêng vào `file_week_metrics`.
- `file_week_risk` lưu `risk_score`, `model_version` và `updated_at`; `risk_score` nằm trong miền `0–1` nhưng không mặc định là xác suất lỗi đã hiệu chuẩn. Hệ số và artifact mô hình được lưu ngoài ClickHouse tại `data/models/` theo quy ước đặt tên `<model_type>-<YYYYMMDD>-<NNN>`.

Qua rà soát lược đồ, các điểm sau được lưu ý khi thiết kế:

- Thời điểm ghi `updated_at` dùng kiểu DateTime64(3) (độ chính xác mili giây); nếu dùng giây, hai lần ghi cùng khóa trong cùng một giây khiến ReplacingMergeTree không xác định được bản ghi mới hơn.

- Materialized View chỉ chạy tại thời điểm chèn dữ liệu: số commit dùng uniqExact nên nạp lặp không làm sai, nhưng tổng số dòng thêm/xóa sẽ bị cộng lặp nếu bản ghi trùng lọt qua; vì vậy mọi lần nạp phải đi qua dropDuplicates và bản ghi bị thay thế không được ghi lại vào bảng nguồn.

- Thời gian lưu theo UTC; tuần bắt đầu vào thứ Hai (`toMonday`) và được xác định theo `committed_at`.

- Tác giả được định danh theo `author_email` để tránh đếm một người nhiều lần khi tên hiển thị khác nhau; email chỉ dùng để nhóm/đếm và không hiển thị trên giao diện.

- Số dòng loc_after phải được tính theo đúng thứ tự commit trong lịch sử Git ngay tại ingestion; không tính sau khi dữ liệu đã đi qua Kafka vì thứ tự đến có thể bị đảo.

- Phân vùng theo tháng chỉ phù hợp với số repository vừa phải; lịch sử rất dài làm tăng số phân vùng.

## 2.5. Thiết kế hành vi của hệ thống

### 2.5.1. Luồng nạp dữ liệu và cập nhật gia tăng

Hình 2.4 mô tả luồng xử lý khi có commit mới. Hệ thống chạy `git fetch` trên từng repository; nếu không có commit mới thì dừng hoặc chờ lần chạy tiếp theo. Nếu có, `ING-01` trích xuất delta bằng `git log --numstat -z` qua bộ phân tích Rust `churn-parser`, `ING-02` ghép delta, khôi phục `loc_after` theo chuỗi first-parent và lọc nhiễu, rồi `KFK-01` đóng gói JSON (`commit` và `file_change`) có `schema_version` gửi vào Kafka `commits.raw`. Spark Structured Streaming (`STR-01`) đọc Kafka, `dropDuplicates` theo `(repo, commit_hash, file_path)` và nạp idempotent vào `file_changes` (`append_new`). Tiếp đó, `MET-01` tính lại Churn và Entropy cho các `(repo, week_start)` bị ảnh hưởng, `ML-04` chấm điểm rủi ro và ghi vào ClickHouse (`replace_scope`). Cuối cùng API và dashboard đọc được kết quả mới.

```mermaid
flowchart TD
    START([Bắt đầu]) --> A["Chạy git fetch trên từng repository (ING-01)"]
    A --> B{"Có commit mới?"}
    B -- "Không" --> FINISH
    B -- "Có" --> C["Trích xuất delta bằng git log --numstat -z<br/>&amp; Rust churn-parser (ING-01)"]
    C --> D["Khôi phục loc_after theo first-parent &amp; lọc nhiễu:<br/>tệp nhị phân, 0/0, merge, tệp sinh tự động, bot (ING-02)"]
    D --> E["Đóng gói JSON (commit, file_change, schema_version)<br/>gửi vào Kafka topic commits.raw (KFK-01)"]
    E --> F["Spark Streaming (STR-01): dropDuplicates theo<br/>(repo, commit_hash, file_path) &amp; nạp file_changes (append_new)"]
    F --> G["MET-01: tính lại Churn &amp; Entropy cho các<br/>(repo, week_start) bị ảnh hưởng (replace_scope)"]
    G --> H["ML-04: chấm điểm rủi ro bằng mô hình logistic<br/>đã huấn luyện &amp; ghi file_week_risk (replace_scope)"]
    H --> I["API (FastAPI) &amp; Dashboard (React) đọc kết quả mới"]
    I --> FINISH([Kết thúc])
```

***Hình 2.4. Luồng nạp dữ liệu và cập nhật gia tăng***

### 2.5.2. Luồng tính độ đo và huấn luyện xếp hạng rủi ro

- Chia thời gian: các đặc trưng được tính trên giai đoạn trước, nhãn is_bugfix lấy ở giai đoạn sau; hai cửa sổ tách riêng để tránh rò rỉ thông tin, kể cả với đặc trưng tần suất sửa lỗi gần đây.

- Với mỗi (repo, tệp, tuần) tính Churn tuyệt đối, Churn tương đối, tần suất churn, số tác giả và đóng góp vào Entropy.

- Đổi mỗi đặc trưng thành hạng phần trăm (`percent_rank`) trong từng cặp `(repo, week_start)` trên các giá trị hợp lệ (`NOT NULL`).

- Huấn luyện hồi quy logistic bằng Spark MLlib trên giai đoạn trước; đánh giá precision@k và tương quan hạng trên giai đoạn sau.

- So sánh với baseline là Churn tuyệt đối; lưu artifact/hệ số mô hình tại `data/models/` và ghi điểm rủi ro vào bảng `file_week_risk` của ClickHouse.

### 2.5.3. Trình tự xem bảng xếp hạng rủi ro

Hình 2.5 mô tả trình tự khi người dùng xem bảng xếp hạng: người dùng chọn repository và tuần, Dashboard gửi yêu cầu GET /risk-ranking; FastAPI kiểm tra tham số rồi truy vấn bảng kết quả trong ClickHouse bằng FINAL, nhận các dòng đã sắp xếp giảm dần theo điểm rủi ro và trả về JSON; Dashboard hiển thị bảng xếp hạng.

```mermaid
sequenceDiagram
    actor U as Người dùng
    participant D as Dashboard (React)
    participant A as API (FastAPI)
    participant C as ClickHouse
    U->>D: 1. Chọn repository và tuần
    D->>A: 2. GET /risk-ranking (repo, week, limit)
    A->>A: 3. Kiểm tra tham số
    A->>C: 4. SELECT ... FINAL ORDER BY risk_score DESC
    C-->>A: 5. Các dòng kết quả
    A-->>D: 6. JSON (mã 200)
    D-->>U: 7. Hiển thị bảng xếp hạng
    Note over U,C: Trường hợp thay thế:<br/>- Tham số sai: API trả mã 4xx, Dashboard báo lỗi tham số.<br/>- Chưa có dữ liệu: API trả danh sách rỗng, Dashboard hiển thị “chưa có dữ liệu”.<br/>- Lỗi hệ thống: API trả mã 5xx, Dashboard báo lỗi và cho phép thử lại.
```

***Hình 2.5. Sơ đồ tuần tự xem bảng xếp hạng rủi ro***

## 2.6. Thiết kế giao diện

Giao diện gồm trang Dashboard chính (`/`) (Hình 2.6) với thanh bộ lọc (repository, khoảng tuần, tuần xem rủi ro), các thẻ KPI tổng hợp, bốn biểu đồ và bảng xếp hạng rủi ro tệp (kèm ngăn kéo chi tiết), cùng trang Giám sát dữ liệu (`/pipeline`) hiển thị trạng thái từ `/health`. Các thành phần giao diện và nguồn dữ liệu được nêu ở Bảng 2.13.

```mermaid
flowchart TB
    HDR["GitHub Activity & Code Churn Analyzer<br/>Cập nhật lần cuối: [thời điểm]"]
    subgraph FILTER["Thanh bộ lọc"]
        direction LR
        F1["Repository ▼"] ~~~ F2["Từ tuần ▼"] ~~~ F3["Đến tuần ▼"]
    end
    subgraph ROW1["Hàng 1"]
        direction LR
        C1["Entropy chuẩn hóa theo tuần<br/>[biểu đồ đường]"] ~~~ C2["Code Churn theo tuần<br/>[biểu đồ cột: dòng thêm / dòng xóa]"]
    end
    subgraph ROW2["Hàng 2"]
        direction LR
        C3["Hoạt động commit theo tuần<br/>[biểu đồ cột]"] ~~~ C4["Commit theo tác giả (top N)<br/>[biểu đồ cột ngang]"]
    end
    TBL["Bảng xếp hạng rủi ro của tệp<br/>Hạng · Tệp · Điểm rủi ro · Churn tương đối · Số tác giả"]
    HDR --> FILTER --> ROW1 --> ROW2 --> TBL
```

***Hình 2.6. Wireframe giao diện dashboard***

***Bảng 2.13. Thành phần giao diện và nguồn dữ liệu***

| **Thành phần**       | **Nội dung**                                        | **Nguồn dữ liệu**    | **Yêu cầu**  |
|----------------------|-----------------------------------------------------|----------------------|--------------|
| Thanh bộ lọc         | Chọn repository, từ tuần, đến tuần, tuần xem rủi ro | GET /repositories    | FR-14               |
| Biểu đồ Entropy      | Entropy chuẩn hóa theo tuần                         | GET /entropy         | FR-08, FR-12, FR-13 |
| Biểu đồ Code Churn   | Dòng thêm/xóa theo tuần                             | GET /churn-weekly    | FR-07, FR-12, FR-13 |
| Hoạt động commit     | Số commit theo tuần và theo tác giả (top N)         | GET /commits-weekly, GET /authors | FR-12, FR-13 |
| Bảng xếp hạng rủi ro | Hạng, tệp, điểm rủi ro, Churn, số tác giả           | GET /risk-ranking    | FR-09, FR-12, FR-13 |
| Chỉ báo cập nhật     | Thời điểm cập nhật lần cuối &amp; trang `/pipeline`     | GET /health          | FR-15               |

# CHƯƠNG 3: XÂY DỰNG HỆ THỐNG

Chương này trình bày môi trường phát triển, cấu trúc dự án, môi trường triển khai thử nghiệm và hướng hiện thực các thành phần chính của hệ thống.

## 3.1. Môi trường phát triển và quản lý mã nguồn

***Bảng 3.1. Công cụ và môi trường phát triển***

| **Hạng mục**     | **Công cụ**                                                    |
|------------------|----------------------------------------------------------------|
| Hệ điều hành     | Windows 11                                                     |
| Ngôn ngữ         | Python (ingestion, Spark job, API); Rust (`churn-parser`); TypeScript (dashboard) |
| Hạ tầng          | Docker, Docker Compose (profile `core`: Kafka chế độ KRaft, ClickHouse); Spark chạy local |
| Xử lý dữ liệu    | Apache Spark (Structured Streaming &amp; Batch, MLlib), Apache Kafka                 |
| Cơ sở dữ liệu    | ClickHouse                                                     |
| Front-end        | React, Recharts                                                |
| Quản lý mã nguồn | Git/GitHub                                                     |

Mã nguồn và tài liệu (Markdown) được quản lý cùng nhau bằng Git trên GitHub.

## 3.2. Cấu trúc dự án

Mã nguồn được chia thành các thư mục tách biệt theo trách nhiệm như dưới đây; ý nghĩa từng thư mục ở Bảng 3.2.

> project/
>
> ├── ingestion/ \# thu thập: git clone/fetch, Rust `churn-parser`, chuẩn hóa LOC/lọc, gửi Kafka
>
> ├── processing/ \# Spark: streaming nạp `file_changes`, `metrics_job` (Churn/Entropy), `ml` (MLlib)
>
> ├── storage/ \# schema dữ liệu, DDL ClickHouse, Materialized View và sink idempotent
>
> ├── tools/ \# công cụ phụ trợ đồng bộ Parquet → ClickHouse (`ch_sync`)
>
> ├── api/ \# FastAPI (7 endpoint GET chỉ đọc)
>
> ├── frontend/ \# dashboard React + TypeScript (MVVM)
>
> ├── deploy/ \# Docker Compose (profile `core`: Kafka, ClickHouse)
>
> ├── docs/ \# tài liệu phân tích thiết kế (`Phan_tich_thiet_ke_he_thong.md`) và task pack (`agent-tasks/`)
>
> └── config/ \# danh sách repository theo dõi và quy tắc làm sạch

***Bảng 3.2. Ý nghĩa các thư mục của dự án***

| **Thư mục** | **Ý nghĩa**                                                                                                 |
|-------------|-------------------------------------------------------------------------------------------------------------|
| ingestion   | Thu thập lịch sử Git, trích xuất Parquet bằng Rust `churn-parser`, khôi phục LOC, làm sạch và gửi Kafka.   |
| processing  | Tác vụ Spark: `streaming` nạp `file_changes`, `metrics_job` tính Churn/Entropy theo scope, `ml` huấn luyện/chấm điểm rủi ro. |
| storage     | Quy ước schema, DDL ClickHouse (`init.sql`), Materialized View và sink idempotent (`_sync_ledger`).         |
| tools       | Công cụ đồng bộ lô từ Parquet vào ClickHouse (`tools/ch_sync`) kèm kiểm tra checksum và manifest.          |
| api         | API đọc dữ liệu (FastAPI, 7 endpoint `GET`) và tài liệu OpenAPI tự sinh.                                    |
| frontend    | Giao diện dashboard (React, TypeScript, Recharts) theo mô hình MVVM.                                        |
| deploy      | Tệp Docker Compose cho hạ tầng lõi (`profile core`: Kafka KRaft, ClickHouse).                               |
| docs        | Tài liệu phân tích – thiết kế – kiểm thử duy nhất và thư mục task pack (`agent-tasks/`).                    |
| config      | Tệp cấu hình danh sách repository (`repos.yaml`) và quy tắc làm sạch (`cleaning_rules.yaml`).              |

## 3.3. Môi trường triển khai thử nghiệm

Hệ thống được triển khai thử nghiệm trên một máy cá nhân chạy Windows 11, bộ xử lý Intel thế hệ 11, RAM 16 GB, ổ SSD 500 GB, card đồ họa RTX 3050 (hệ thống không sử dụng GPU). Hạ tầng lõi gồm Kafka (`apache/kafka:3.8.0`) và ClickHouse (`clickhouse/clickhouse-server:24.3`) chạy bằng Docker Compose qua profile `core`; các job Spark (chế độ `local`), FastAPI và React chạy trực tiếp trên host để giảm tải bộ nhớ. Tệp `config/repos.yaml` khai báo 10 repository mã nguồn mở. Trong lần đo ở Chương 4, ClickHouse có dữ liệu của **9 repository**. Tổng **3.439.942 dòng** do `GET /health` trả về là tổng số dòng của 5 bảng phân tích có đơn vị thống kê khác nhau (xem §4.3.3).

## 3.4. Hiện thực các thành phần chính

### 3.4.1. Thu thập, xử lý luồng và tính độ đo bằng Apache Spark

- **Nạp luồng (`processing/streaming`, `STR-01`)**: Spark Structured Streaming đọc topic Kafka `commits.raw`, phân tích JSON theo `schema_version = 1`, cách ly bản ghi lỗi/binary sang vùng `quarantine`, `dropDuplicates` theo khóa `(repo, commit_hash, file_path)` và ghi vào `file_changes` của ClickHouse bằng `ClickHouseSink` (chế độ `append_new` chống cộng lặp `daily_activity_mv`).
- **Tính độ đo theo phạm vi tuần (`processing/metrics_job`, `MET-01`)**: Tính Churn và Entropy chuẩn hóa theo cặp `(repo, week_start)` bị ảnh hưởng và cập nhật ClickHouse qua `replace_scope` (hoặc đồng bộ từ Parquet bằng `tools/ch_sync`).
- **Học máy xếp hạng rủi ro (`processing/ml`, `ML-01`..`ML-04`)**: `ML-01` gán nhãn `is_bugfix` ra Parquet `data/labels/commit_labels/`; `ML-02`..`ML-04` dựng đặc trưng có cửa sổ đệm 4 tuần chống rò rỉ dữ liệu, chuẩn hóa `percent_rank` theo `(repo, week_start)`, lưu artifact mô hình ở `data/models/` và ghi điểm rủi ro vào `file_week_risk`.

### 3.4.2. API đọc dữ liệu

API gồm 7 endpoint `GET` chỉ đọc (`api/app/main.py`), dùng connection pool (`LifoQueue`) kết nối tới ClickHouse (`127.0.0.1`), ẩn `author_email` thông qua `opaque_author_id`, và có tài liệu OpenAPI tự sinh bởi FastAPI (Bảng 3.3).

***Bảng 3.3. Các endpoint của API***

| **Endpoint**        | **Tham số**                       | **Kết quả**                                                                 |
|---------------------|-----------------------------------|-----------------------------------------------------------------------------|
| GET /repositories   | không                             | Danh sách repository cấu hình và phạm vi tuần dữ liệu có sẵn               |
| GET /risk-ranking   | repo, week, limit                 | Danh sách tệp xếp theo điểm rủi ro giảm dần (kèm Churn, số tác giả)         |
| GET /entropy        | repo, from, to                    | Chuỗi theo tuần gồm `n_files`, `total_churn`, `entropy_raw`, `entropy_norm` |
| GET /churn-weekly   | repo, from, to                    | Chuỗi tổng hợp `added`, `deleted`, `churn_abs` theo tuần                    |
| GET /commits-weekly | repo, from, to                    | Chuỗi số `commits` và `bugfix_commits` (nếu có nhãn trong ClickHouse)       |
| GET /authors        | repo, from, to, limit             | Top tác giả theo số commit (`author_id` ẩn danh, `author_name`, dòng thêm/xóa) |
| GET /health         | không                             | Tình trạng API, kết nối ClickHouse, độ mới pipeline và số bản ghi 5 bảng    |

# CHƯƠNG 4: KIỂM THỬ

Chương này trình bày kế hoạch và thiết kế kiểm thử bám theo các yêu cầu ở Chương 2. Các ca kiểm thử được lựa chọn thông số sao cho thực hiện được trong khoảng một tháng trên máy thử nghiệm ở mục 3.3.

## 4.1. Kế hoạch kiểm thử hệ thống

***Bảng 4.1. Nội dung, phương pháp và tiêu chí đạt của kiểm thử hệ thống***

| **Nội dung**                | **Phương pháp**                                                                                                                                                                               | **Tiêu chí đạt**                                                          |
|-----------------------------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|---------------------------------------------------------------------------|
| Tính đúng của độ đo         | So sánh kết quả pipeline với kết quả tính độc lập (tính tay hoặc script riêng) trên repository nhỏ (khoảng 300 commit); đối chiếu số dòng ước lượng bằng cộng dồn với số dòng thực tế của tệp | Khớp kết quả; sai số do đổi tên/gộp tệp được ghi nhận                     |
| Giá trị của xếp hạng rủi ro | precision@k ($k = 10$ và $k = 20$) và tương quan hạng giữa điểm rủi ro và nhãn ở giai đoạn sau (chia theo thời gian, không chia ngẫu nhiên), so với baseline Churn tuyệt đối                  | Cao hơn baseline                                                          |
| Khử trùng lặp               | Nạp lặp hoặc phát lại cùng dữ liệu, so số bản ghi trước và sau                                                                                                                                | Không có bản ghi trùng khóa                                               |
| Hiệu năng                   | Đo thời gian chạy đầy đủ, thông lượng (bản ghi/giây), độ trễ từ Kafka đến truy vấn được, thời gian phản hồi truy vấn                                                                          | Truy vấn dưới 100 ms; độ trễ dưới 5 phút; chạy đầy đủ dưới khoảng 30 phút |
| Khả năng mở rộng            | Đo thời gian xử lý khi tăng dần kích thước dữ liệu (1, 5, 10 repository) và thay đổi số lõi Spark (trên một máy)                                                                              | Ghi nhận xu hướng; kết luận có giới hạn                                   |

Các giá trị mục tiêu cụ thể cho thông lượng được đặt sau khi đo baseline, không đặt trước khi có số đo.

## 4.2. Thiết kế test cases

Các ca kiểm thử được thiết kế bám theo RTM (Bảng 2.8) và trình bày ở Bảng 4.2.

***Bảng 4.2. Danh sách ca kiểm thử***

| **Mã** | **Yêu cầu**   | **Mục tiêu**             | **Dữ liệu / điều kiện**                                                                                     | **Các bước**                                                                                            | **Kết quả mong đợi**                                                            |
|--------|---------------|--------------------------|-------------------------------------------------------------------------------------------------------------|---------------------------------------------------------------------------------------------------------|---------------------------------------------------------------------------------|
| TC-01  | FR-04         | Lọc nhiễu                | Commit mẫu có tệp nhị phân, thay đổi chỉ khoảng trắng, merge commit, lockfile, commit của bot và tệp thường | Chạy bước làm sạch trên commit mẫu                                                                      | Chỉ còn bản ghi của tệp thường; số bản ghi đúng như dự tính                     |
| TC-02  | FR-06, NFR-06 | Khử trùng lặp hai lớp    | Tập 1.000 bản ghi đã biết                                                                                   | Nạp cùng tập hai lần vào Kafka; chạy hợp nhất; truy vấn bằng FINAL                                      | Số bản ghi vẫn bằng 1.000, không có khóa trùng                                  |
| TC-03  | FR-07, NFR-05 | Tính đúng Code Churn     | Repository nhỏ (khoảng 300 commit) có lịch sử biết trước                                                    | Chạy pipeline; tính độc lập bằng script riêng; so sánh                                                  | Churn tuyệt đối và tương đối khớp; sai số số dòng được ghi nhận                 |
| TC-04  | FR-08, NFR-05 | Tính đúng Entropy        | Tuần chỉ có 1 tệp; tuần có n tệp churn bằng nhau; tuần ngẫu nhiên                                           | Chạy pipeline và so với script độc lập                                                                  | Lần lượt bằng 0; bằng 1; khớp script                                            |
| TC-05  | FR-03, FR-10  | Cập nhật gia tăng        | Repository thử đã nạp; tạo 3 commit mới                                                                     | Chạy git fetch và pipeline                                                                              | Chỉ 3 commit mới được gửi; chỉ (repo, tệp, tuần) bị ảnh hưởng có bản ghi mới    |
| TC-06  | FR-09, NFR-07 | Đánh giá xếp hạng rủi ro | Đặc trưng giai đoạn trước, nhãn giai đoạn sau; tập 10 repository                                            | Huấn luyện hồi quy logistic; tính precision@k với $k = 10$ và $k = 20$; so với baseline Churn tuyệt đối | precision@k của mô hình cao hơn baseline                                        |
| TC-07  | FR-12         | API /risk-ranking        | Repo và tuần hợp lệ; tham số sai; repo chưa có dữ liệu                                                      | Gọi API với từng trường hợp                                                                             | Mã 200 và danh sách giảm dần theo điểm; mã 4xx; danh sách rỗng                  |
| TC-08  | FR-12, FR-15  | API /entropy và /health  | Dữ liệu đã nạp                                                                                              | Gọi hai endpoint                                                                                        | Mã 200; JSON đúng lược đồ OpenAPI                                               |
| TC-09  | FR-13, FR-14  | Dashboard và bộ lọc      | Dữ liệu đã nạp của ít nhất 2 repository                                                                     | Mở dashboard; đổi repository và khoảng tuần                                                             | Các biểu đồ và bảng cập nhật đúng theo bộ lọc                                   |
| TC-10  | NFR-01        | Thời gian truy vấn       | Dữ liệu đã tổng hợp trước của 10 repository                                                                 | Chạy lặp 100 lần các truy vấn dashboard; đo p50, p95                                                    | p95 dưới 100 ms                                                                 |
| TC-11  | NFR-02        | Độ trễ cập nhật          | Repository thử                                                                                              | Tạo commit mới; đo từ lúc vào Kafka đến lúc truy vấn được trong ClickHouse; lặp 10 lần, lấy trung vị    | Dưới 5 phút                                                                     |
| TC-12  | NFR-04        | Ổn định bộ nhớ           | Luồng dữ liệu từ 500.000 bản ghi cấp tệp trở lên, chạy liên tục 2 giờ                                       | Theo dõi bộ nhớ Spark Executor                                                                          | Không xảy ra lỗi OOM                                                            |
| TC-13  | FR-02, FR-05  | Thu thập và gửi Kafka    | Repository nhỏ                                                                                              | Chạy ingestion; đếm thông điệp trong topic                                                              | Số thông điệp bằng số bản ghi cấp tệp sau lọc; mỗi thông điệp có schema_version |
| TC-14  | FR-01         | Cấu hình repository      | Tệp cấu hình 2 repository; một dòng sai định dạng                                                           | Khởi động ingestion                                                                                     | Chỉ theo dõi repository hợp lệ; dòng sai báo lỗi rõ ràng                        |

## 4.3. Thực thi test cases

Đợt kiểm thử ngày 18/12/2026 sử dụng môi trường mô tả tại §3.3. Trong 9 repository có dữ liệu trên ClickHouse, `sqlite_sqlite` và `postgres_postgres` có dữ liệu ở cả 5 bảng phân tích. Mỗi phép đo sử dụng tập dữ liệu ghi tại Bảng 4.3 và Bảng 4.4. Ngày 29/12/2026, tác giả kiểm thử lại API và dashboard, kiểm tra trường hợp tuần không còn dữ liệu nguồn và huấn luyện lại mô hình xếp hạng trên 5 repository. Mục 4.3.4 trình bày riêng các kết quả bổ sung.

Bảng 4.3 đối chiếu kết quả đã ghi nhận với Bảng 4.2. Một ca **đạt** khi kết quả đáp ứng các điều kiện và kỳ vọng đã nêu, **đạt một phần** khi chỉ kiểm chứng được một phần tiêu chí hoặc phạm vi dữ liệu, và **chưa đạt** khi hành vi quan sát được trái với kỳ vọng chính. Mục 4.3.3 phân biệt số liệu của đợt kiểm thử với các kết quả đã được đối chiếu lại.

### 4.3.1. Kết quả kiểm thử chức năng

***Bảng 4.3. Kết quả thực thi test cases***

| **Mã** | **Yêu cầu** | **Kết quả quan sát thực tế** | **Đánh giá** | **Ghi chú / Hạn chế** |
|---|---|---|---|---|
| TC-01 | FR-04 | `tests/processing/test_cleaning.py` (4/4 pass) và bộ chuẩn hóa `ING-02` lọc đúng tệp nhị phân, dòng `0/0`, merge commit, lockfile/vendor/generated, bot và mốc thời gian | Đạt một phần | Phần phát hiện thay đổi chỉ khoảng trắng và gộp đường dẫn đổi tên (`--no-renames`) được hoãn sang giai đoạn sau theo quyết định `DEC-29` (`GAP-19`) |
| TC-02 | FR-06, NFR-06 | Gửi lặp 1.000 bản ghi 2 lần (2.000 sự kiện) qua Kafka → Spark Structured Streaming → ClickHouse (trên database kiểm thử cô lập): `file_changes FINAL` còn đúng **1.000** dòng (1.000 khóa duy nhất), `daily_activity` giữ đúng `added = 5.000`, `deleted = 2.000` | Đạt | Không phát sinh bản ghi trùng khóa và không cộng lặp Materialized View |
| TC-03 | FR-07, NFR-05 | Chạy trọn luồng `ING-01` → `churn-parser` → `ING-02` → `MET-01` trên repo Git 300 commit (gồm merge + rename): **46/46** dòng tuần khớp 100% script tính độc lập; **299/299** giá trị `loc_after` khớp `git show` | Đạt | Trên repo nhỏ dài hạn có rename, `--no-renames` sẽ tách lịch sử tệp mới thành chuỗi mới |
| TC-04 | FR-08, NFR-05 | `tests/processing/test_entropy.py` (4/4 pass): tuần `n=1` cho `0,0`, tuần `n` tệp churn đều cho `1,0`, tuần `n=0` giữ `NULL`, tổng `entropy_contrib` khớp `entropy_raw` và khớp script độc lập | Đạt | — |
| TC-05 | FR-03, FR-10 | Tạo 3 commit mới ở tuần `2026-03-09`: `ING-01 --mode incremental` trích xuất đúng 3 commit, `ING-02` ghép delta trước khi tính LOC, `MET-01` cập nhật đúng tuần `2026-03-09` (`churn_count = 3`), các tuần cũ không đổi | Đạt một phần | `KFK-01 --mode incremental` vẫn phát lại toàn bộ dữ liệu đã chuẩn hóa của repo. Khi một tuần mất hết dữ liệu nguồn, `MET-01` vẫn để lại kết quả cũ (§4.3.4). |
| TC-06 | FR-09, NFR-07 | Trên SQLite, `precision@10` đạt 1,00 so với 0,70 của baseline. Lần chạy ngày 29/12 trên 5 repo đạt `precision@10` là 0,90 so với 0,00 và `precision@20` là 0,95 so với 0,00. | Đạt một phần | Chưa đánh giá trên đủ 10 repo. Kết quả dựa trên nhãn gián tiếp. Bảng 4.4 tách riêng hai lần đánh giá đa repo. |
| TC-07 | FR-12 | Gọi `GET /risk-ranking` trên ClickHouse 9 repo: trả mã 200 với danh sách giảm dần theo `risk_score`, trả 422 khi sai tham số, trả `[]` với repo không có dữ liệu | Đạt | Kết quả kiểm thử đơn vị và phạm vi kiểm thử tích hợp được trình bày ở §4.3.3. |
| TC-08 | FR-12, FR-15 | Gọi `GET /entropy` (98 dòng), `GET /health` (`status = ok`, `total = 3.439.942`) và `GET /openapi.json` (đủ 7 endpoint chỉ đọc `GET`) | Đạt | — |
| TC-09 | FR-13, FR-14 | Ngày 29/12, trên Chrome kết nối API thật, chuyển từ SQLite sang PostgreSQL, thu hẹp khoảng từ 12 xuống 4 tuần và đổi tuần xem rủi ro. Biểu đồ cập nhật theo khoảng đã chọn. Tệp đầu bảng khớp API ở cả 4 trạng thái. | Đạt | Xem Hình 4.1, Hình 4.2 và kết quả đối chiếu trong §4.3.4. |
| TC-10 | NFR-01 | Sau khi dùng `127.0.0.1` và `LifoQueue` connection pool, lặp 100 lần/endpoint trên dữ liệu 9 repo: toàn bộ 7/7 endpoint đạt `p95 < 100 ms` (dao động `23,12 ms` đến `85,22 ms`) | Đạt một phần | Đạt ngưỡng trên dữ liệu 9 repo. Kế hoạch yêu cầu 10 repo có dữ liệu tổng hợp. |
| TC-11 | NFR-02 | Lặp 10 lần gửi commit mới vào Kafka → Spark Structured Streaming → truy vấn `file_changes FINAL` trên ClickHouse: trung vị **11,093 giây** (min `8,401 s`, max `15,913 s`), dưới ngưỡng 5 phút | Đạt | Đo bằng 10 micro-batch `availableNow` liên tiếp trên cùng `SparkSession` |
| TC-12 | NFR-04 | Xử lý **4.536.284** bản ghi cấp tệp thật (`torvalds_linux`, `mozilla-firefox_firefox`, `nodejs_node`, `microsoft_vscode`, `kubernetes_kubernetes`, 2025–2026) trong **12,6 giây**, RSS driver `155,9 MB`, không lỗi OOM | Đạt một phần | Đạt mốc ≥ 500.000 bản ghi không OOM, nhưng chưa chạy soak test liên tục đủ 2 giờ |
| TC-13 | FR-02, FR-05 | Chạy `ING-01` → `ING-02` → `KFK-01` trên repo 300 commit: phát 299 sự kiện `file_change` và 298 sự kiện `commit`; consumer nhận đủ 100% với `schema_version = 1` | Đạt một phần | Đã xác nhận số sự kiện nhận được so với số đã phát. Chưa có số đếm độc lập các dòng cấp tệp sau lọc để đối chiếu với 299 sự kiện `file_change`. Sự kiện `commit` được đếm riêng. |
| TC-14 | FR-01 | Chạy `load_config` với file YAML 2 repository có 1 mục thiếu `clone_url`: hệ thống báo lỗi rõ ràng `ConfigError` tại `repositories[2]: thiếu trường clone_url` | Chưa đạt | `load_config` báo đúng lỗi nhưng dừng toàn bộ quá trình, nên repository hợp lệ cũng không được xử lý như Bảng 4.2 yêu cầu. |

Trong 14 ca kiểm thử, **7 ca đạt** (TC-02, TC-03, TC-04, TC-07, TC-08, TC-09, TC-11), **6 ca đạt một phần** (TC-01, TC-05, TC-06, TC-10, TC-12, TC-13) và **1 ca chưa đạt** (TC-14). Kết quả này tính cả lần kiểm thử lại TC-09 ngày 29/12. Trường hợp tuần rỗng được xét bổ sung cho TC-05 và không làm tăng số ca trong kế hoạch.

Trong quá trình kiểm thử, tác giả đã sửa lỗi đọc nhầm `_metadata.json` khi huấn luyện `ML-03`, điều chỉnh kết nối ClickHouse để giảm độ trễ API và bổ sung bước suy ra `repo` và `week_start` từ phân vùng Hive khi `KFK-01` đọc Parquet.

### 4.3.2. Kết quả đo hiệu năng và đánh giá xếp hạng

***Bảng 4.4. Kết quả đo hiệu năng và đánh giá xếp hạng***

| **Hạng mục (Bảng 4.1)** | **Yêu cầu** | **Thông số / Tập đo** | **Kết quả đo thực tế** | **Đánh giá** |
|---|---|---|---|---|
| Thời gian phản hồi truy vấn (100 lần/endpoint, 9 repo) | NFR-01 | `GET /risk-ranking` (100 dòng) | `p50 = 20,64 ms` \| `p95 = 23,12 ms` \| `max = 26,98 ms` | Đạt ngưỡng trên tập đã đo |
| | NFR-01 | `GET /churn-weekly` (98 tuần) | `p50 = 22,35 ms` \| `p95 = 32,16 ms` \| `max = 66,61 ms` | Đạt ngưỡng trên tập đã đo |
| | NFR-01 | `GET /entropy` (98 tuần) | `p50 = 23,47 ms` \| `p95 = 37,41 ms` \| `max = 56,09 ms` | Đạt ngưỡng trên tập đã đo |
| | NFR-01 | `GET /authors` (top 8) | `p50 = 26,50 ms` \| `p95 = 39,98 ms` \| `max = 51,27 ms` | Đạt ngưỡng trên tập đã đo |
| | NFR-01 | `GET /commits-weekly` (98 tuần) | `p50 = 35,82 ms` \| `p95 = 55,76 ms` \| `max = 93,81 ms` | Đạt ngưỡng trên tập đã đo |
| | NFR-01 | `GET /health` (tổng 3.439.942 dòng) | `p50 = 54,34 ms` \| `p95 = 65,80 ms` \| `max = 115,52 ms` | Đạt ngưỡng trên tập đã đo |
| | NFR-01 | `GET /repositories` (10 mục, gồm cả repo trong cấu hình) | `p50 = 69,21 ms` \| `p95 = 85,22 ms` \| `max = 105,01 ms` | Đạt ngưỡng trên tập đã đo |
| Độ trễ cập nhật Kafka → ClickHouse | NFR-02 | 10 vòng lặp micro-batch | Trung vị **11,093 s** (8,401 s – 15,913 s) | Đạt (< 5 phút) |
| Thông lượng & ổn định bộ nhớ | NFR-03, NFR-04 | 5 repo lớn 2025–2026 (`4.536.284` bản ghi) | **12,6 s** \| **360.022,5 bản ghi/s** \| RSS `155,9 MB` \| **0 OOM** | Chưa đủ căn cứ cho NFR-03. Chưa chạy liên tục 2 giờ theo NFR-04. |
| Tính đúng độ đo & sai số LOC | NFR-05 | Repo Git 300 commit (`46` file-week) | Khớp 100% độ đo; `299/299` `loc_after` khớp `git show` | Đạt |
| Giá trị xếp hạng rủi ro (đơn repo) | NFR-07 | `sqlite_sqlite` (`test = 950`, pos `0,30`) | `precision@10`: **1,00** vs `0,70`; `precision@20`: **0,95** vs `0,65`; Spearman: **0,438** vs `0,084` | Vượt baseline trên tập đã đo |
| Giá trị xếp hạng rủi ro (18/12) | NFR-07 | 5 repo (`test = 96.460`, pos `0,265`) | `precision@10`: **0,80** vs `0,00`; `precision@20`: **0,65** vs `0,10`; Spearman: **0,319** vs `0,085` | Ghi nhận trước đây, chưa đối chiếu được tệp đánh giá |
| Xếp hạng rủi ro đa repo (29/12) | NFR-07 | 5 repo (`test = 102.098`, tỷ lệ dương `0,2144`) | Mô hình so với baseline Churn tuyệt đối đạt `precision@10` **0,90** so với `0,00`, `precision@20` **0,95** so với `0,00`, Spearman **0,265** so với `0,154` | Vượt baseline trên tập kiểm tra gộp (§4.3.4) |
| Mở rộng theo kích thước dữ liệu (`year=2026`) | NFR-10 | 1 repo (`9.566` dòng) → 5 repo (`830.189` dòng) → 9 repo (`2.758.454` dòng) | **1,65 s** → **3,94 s** → **8,39 s** (thông lượng tăng từ `5.797,6` lên `328.778,8` dòng/s) | Đã đo đến 9 trong 10 repo dự kiến |
| Mở rộng theo số lõi Spark (`5 repo`, `year=2026`) | NFR-10 | `local[1]` → `local[2]` → `local[4]` (`363.847` dòng tuần) | **11,74 s** → **10,13 s** (`1,16×`) → **9,49 s** (`1,24×`) | Ghi nhận tăng tốc trên một máy |

Nhận xét thực nghiệm:

- **Hiệu năng truy vấn và xử lý.** Trên dữ liệu của 9 repository, `p95` của 7 endpoint nằm trong khoảng `23,12–85,22 ms`, dưới ngưỡng 100 ms của NFR-01. Thời gian `8,39 giây` áp dụng cho phép đo Spark trên dữ liệu năm 2026 của 9 repository. Thời gian `12,6 giây` ứng với phép đo tải trên 5 repository giai đoạn 2025–2026. Chưa có phép đo từ đầu đến cuối cho một lần chạy đầy đủ trên tập dữ liệu mục tiêu để xác nhận ngưỡng 30 phút của NFR-03.
- **Xếp hạng rủi ro.** Trên các tập kiểm tra chia theo thời gian, mô hình hồi quy logistic có `precision@10`, `precision@20` và hệ số Spearman cao hơn baseline `churn_abs`. Kết quả phản ánh khả năng xếp hạng theo nhãn gián tiếp đang dùng. Chưa có thí nghiệm tách riêng ảnh hưởng của việc chuẩn hóa theo hạng phần trăm và đặc trưng lịch sử sửa lỗi.
- **Mở rộng trên một máy.** Với 5 repository, thời gian giảm từ `11,74 giây` khi dùng 1 lõi xuống `9,49 giây` khi dùng 4 lõi, tương ứng mức tăng tốc `1,24×`. Phép đo theo kích thước dữ liệu sử dụng 1, 5 và 9 repository, thấp hơn mốc cuối 10 repository trong kế hoạch. Chưa có số đo riêng về I/O và chi phí điều phối để xác định nguyên nhân giới hạn tăng tốc.

### 4.3.3. Nguồn số liệu và phạm vi kiểm chứng

**Dữ liệu ClickHouse.** Hàm `query_repositories` trong `api/app/queries.py` hợp nhất danh sách repository từ dữ liệu truy vấn và tệp cấu hình. Vì vậy, `GET /repositories` có thể trả về 10 mục khi chỉ 9 repository có dữ liệu. Trường `record_counts.total` của `GET /health` cộng số dòng của `file_changes`, `file_week_metrics`, `file_week_risk`, `repo_week_entropy` và `daily_activity`. Tổng 3.439.942 dòng bao gồm cả dữ liệu chi tiết và các bảng tổng hợp nên không thể dùng để suy ra số commit hay số thay đổi tệp duy nhất.

**Kiểm thử API và giao diện.** Ngày 29/12, lệnh `python -m pytest -p no:cacheprovider tests/api -q` với `CLICKHOUSE_INTEGRATION=1` cho [8/8 kiểm thử đạt](minh-chung/2026-12-29/api.txt), gồm 7 kiểm thử đơn vị dùng ClickHouse giả lập và 1 kiểm thử tích hợp trên ClickHouse 24.3.18.7 trong cơ sở dữ liệu tạm. Phía giao diện đã đạt 19/19 kiểm thử khi chạy `npm test` và vượt qua bước kiểm tra kiểu `tsc --noEmit`. Kịch bản trên trình duyệt sử dụng FastAPI và ClickHouse thật được trình bày ở §4.3.4.

**Bằng chứng xếp hạng.** Tệp `data/models/risk_logistic/risk_logistic-20261218-001/metadata.json` lưu kết quả tại `evaluation.test` trên 950 mẫu. Trong 10 và 20 vị trí đầu, mô hình lần lượt có 10 và 19 mẫu dương tính, so với 7 và 13 mẫu của baseline. Các tỷ lệ tương ứng và hệ số Spearman khớp với dòng đơn repository ở Bảng 4.4. Đây là kết quả đọc từ mô hình đã lưu. Chưa đối chiếu được kết quả 5 repository ngày 18/12 với tệp đánh giá tương ứng của 96.460 mẫu.

**Giới hạn kiểm chứng.** Kết quả về độ trễ Kafka, thông lượng, mức sử dụng bộ nhớ, khả năng mở rộng và thời gian phản hồi API ở Bảng 4.4 thuộc đợt đo ngày 18/12. Đợt ngày 29/12 không đo lại các chỉ tiêu hiệu năng này.

### 4.3.4. Kiểm thử bổ sung ngày 29/12/2026

**Dashboard với dữ liệu thật (TC-09).** Trình duyệt Chrome chạy tự động bằng Playwright, truy cập giao diện React ở chế độ `VITE_DATA_SOURCE=api`. FastAPI đọc dữ liệu từ ClickHouse. [Truy vấn theo repository](minh-chung/2026-12-29/repositories.jsonl) xác nhận 9 repository có dòng trong `file_week_metrics`. [Phản hồi của API](minh-chung/2026-12-29/health.json) cho thấy dịch vụ hoạt động (`status = ok`) nhưng dữ liệu đã quá ngưỡng cập nhật (`pipeline.status = stale`). Ca này kiểm tra tương tác với dữ liệu đã lưu.

1. Chọn SQLite rồi chuyển sang PostgreSQL, giữ khoảng 31/08–16/11/2026. Với tuần rủi ro 16/11, tệp đứng đầu đổi từ `src/shell.c.in` sang `doc/src/sgml/config.sgml`.
2. Chọn khoảng 4 tuần từ 26/10 đến 16/11. Ba API Entropy, Churn và commit theo tuần đều giảm từ 12 xuống 4 dòng. Các chuỗi cột theo tuần trên giao diện giảm tương ứng. Tuần xem rủi ro vẫn là 16/11 nên tệp đầu bảng giữ nguyên.
3. Đổi tuần xem rủi ro sang 09/11. Tệp đứng đầu chuyển thành `src/bin/pg_dump/pg_dump.c`. Trong cả bốn trạng thái, trang đầu hiển thị 10 tệp và tệp đầu tiên khớp phản hồi `GET /risk-ranking`. [Nhật ký trình duyệt](minh-chung/2026-12-29/ui.json) lưu tham số, mã HTTP và số dòng để đối chiếu.

![Dashboard SQLite trong 12 tuần](minh-chung/2026-12-29/sqlite.png)

***Hình 4.1. Dashboard SQLite trong 12 tuần***

![Dashboard PostgreSQL trong 4 tuần](minh-chung/2026-12-29/risk.png)

***Hình 4.2. Dashboard PostgreSQL trong 4 tuần và bảng rủi ro tuần 09/11/2026***

**Tính lại tuần rỗng (TC-05, FR-10).** Trong cơ sở dữ liệu cô lập, tác giả sao chép một dòng thay đổi tệp của SQLite cho mỗi tuần A (05/10) và B (12/10). Lần chạy đầu của `MET-01` tạo một dòng cho mỗi tuần ở từng bảng `file_week_metrics` và `repo_week_entropy`. Sau khi xóa dòng nguồn của A trong bản sao, truy vấn `file_changes FINAL` chỉ còn B.

Khi tính lại riêng A, tác vụ báo phạm vi 0 tuần. Khi tính lại tiếp cả A và B, tác vụ chỉ xử lý 1 tuần. [Kết quả truy vấn sau từng bước](minh-chung/2026-12-29/week.json) cho thấy cả hai lần đều còn 1 dòng cũ của A trong mỗi bảng tổng hợp. **Trường hợp này chưa đạt** vì phạm vi ghi thay thế được suy ra từ các tuần còn dữ liệu. Việc sửa dữ liệu nguồn có thể khiến dashboard tiếp tục hiển thị độ đo đã hết hiệu lực.

**Huấn luyện và đánh giá lại trên 5 repository (TC-06).** Lần chạy bổ sung dùng Spark MLlib ở chế độ `local[3]`, đọc các phân vùng tuần từ 05/01 đến 16/11/2026 của SQLite, PostgreSQL, Node.js, Godot và VS Code. Bộ phân loại đã lưu `bugfix_logistic_tfidf-20261218-001` tạo nhãn commit. Sau khi ghép nhãn, không có dòng thay đổi tệp nào thiếu nhãn. Đặc trưng lịch sử và nhãn tương lai dùng cửa sổ 4 tuần. Dữ liệu trước 05/01 không được đưa vào lần chạy này nên đặc trưng lịch sử ở đầu kỳ có thể chưa đủ 4 tuần.

Sau khi loại các mẫu thiếu đặc trưng hoặc chưa đủ cửa sổ nhãn, tập huấn luyện có 210.206 mẫu (05/01–01/06), tập xác thực có 152.382 mẫu (29/06–03/08) và tập kiểm tra có 102.098 mẫu (07/09–19/10). Ngày nêu trên là ngày đầu tuần. Tập kiểm tra gồm 68.827 mẫu Node.js, 24.749 mẫu VS Code, 6.406 mẫu Godot, 1.566 mẫu PostgreSQL và 550 mẫu SQLite.

Theo [kết quả đánh giá](minh-chung/2026-12-29/eval.json) và [thông tin mô hình](minh-chung/2026-12-29/metadata.json), mô hình xếp đúng 9 mẫu dương tính trong 10 vị trí đầu và 19 trong 20 vị trí đầu. Baseline không có mẫu dương tính trong 20 vị trí đầu. Các chỉ số tính trên tập gộp, trong đó Node.js chiếm phần lớn số mẫu. Chưa thể kết luận mô hình vượt baseline ở từng repository. Tập kiểm tra khác lần đo 18/12 nên chênh lệch giữa hai lần đo chưa chứng minh mô hình đã cải thiện.

# CHƯƠNG 5: KẾT LUẬN

Đồ án đã xây dựng ứng dụng **Phân tích hoạt động và biến động mã nguồn (Code Churn Analyzer)** bám sát quy trình phát triển phần mềm và kiến trúc hướng sự kiện `Git → Kafka → Spark → ClickHouse → FastAPI → React`. Các thành phần đã triển khai gồm thu thập lịch sử Git và trích xuất commit mới (`ING-01`), chuẩn hóa/làm sạch dữ liệu và khôi phục `loc_after` theo chuỗi first-parent (`ING-02`), phát và tiêu thụ sự kiện qua Kafka (`KFK-01`, `STR-01`), lưu trữ idempotent trên ClickHouse kèm Materialized View (`CH-01`, `SYNC-01`), tính toán độ đo Code Churn và Entropy chuẩn hóa (`MET-01`), phân loại `is_bugfix` và huấn luyện/chấm điểm rủi ro bằng Spark MLlib (`ML-01`..`ML-04`), cung cấp 7 endpoint API chỉ đọc (`api/`) và giao diện dashboard (`frontend/`).

Theo Bảng 4.3, 7 ca đạt, 6 ca đạt một phần và 1 ca chưa đạt trong tổng số 14 ca kiểm thử. Trên dữ liệu của 9 repository, cả 7 endpoint có `p95` dưới 100 ms. Độ trễ trung vị từ Kafka đến khi truy vấn được `file_changes FINAL` là 11,093 giây. Mô hình xếp hạng vượt baseline Churn tuyệt đối trên các tập đã đo gồm 1 và 5 repository. Kết quả này chưa xác nhận hiệu năng truy vấn và chất lượng xếp hạng trên đủ 10 repository theo kế hoạch. Kiểm thử trên trình duyệt xác nhận dashboard cập nhật theo bộ lọc với dữ liệu thật. Kiểm thử hiệu chỉnh dữ liệu phát hiện giới hạn của cơ chế tính lại tuần rỗng.

## 5.1. Hạn chế còn tồn tại

Bên cạnh các kết quả đạt được, hệ thống vẫn còn một số hạn chế đã được ghi nhận trung thực trong quá trình thực thi và kiểm thử:

1. **Xử lý thay đổi chỉ khoảng trắng và tệp đổi tên (`FR-04`, `GAP-19`):** Bước chuẩn hóa hiện giữ `--no-renames` và lọc dòng `0/0` theo quyết định `DEC-29`; chưa phân tích diff để loại bỏ các thay đổi thuần khoảng trắng và chưa ghép chuỗi đổi tên về cùng một định danh tệp. Điều này có thể làm tách lịch sử và gây sai số `loc_after` trên các tệp đổi tên nhiều lần ở lịch sử dài.
2. **Phạm vi kiểm chứng thực nghiệm.** Chưa có số đo thời gian của một lần chạy đầy đủ để kết luận về NFR-03. Các phép đo tải và độ trễ ở Bảng 4.4 chỉ phản ánh từng phần của hệ thống.
   - Chưa chạy soak test luồng streaming liên tục đủ 2 giờ cho `TC-12` (mới kiểm chứng tải `4,54 triệu` bản ghi trong `12,6 giây`).
   - Chưa thực hiện gán nhãn thủ công ~200 commit để đánh giá độc lập độ chính xác của bộ phân loại `is_bugfix` (`ML-01`); nhãn hiện tại vẫn là nhãn proxy từ từ khóa yếu. Ngoài ra, nhãn `is_bugfix` hiện xuất ra Parquet `data/labels/commit_labels/` (chưa ghi ngược vào `file_changes.is_bugfix` trong ClickHouse) nên `GET /commits-weekly` trả `bugfix_commits: null`.
   - Nếu hiệu chỉnh làm mất dòng nguồn cuối cùng của một tuần, `MET-01` chưa loại bỏ độ đo cũ của tuần đó ở cả hai bảng tổng hợp (TC-05, §4.3.4).
3. **Đóng gói và vận hành (`GAP-24`, `KFK-01`):** `deploy/docker-compose.yml` mới đóng gói profile `core` (Kafka, ClickHouse); các job Spark, API và frontend vẫn chạy trực tiếp trên host. Cờ `--mode incremental` của `KFK-01` hiện vẫn phát lại toàn bộ normalized feed của repository và dựa vào cơ chế chống trùng ở tầng sau.
4. **Giới hạn phần cứng đơn nút (`NFR-10`):** Các bài đo hiệu năng và mở rộng mới thực hiện trên một máy cá nhân 16 GB RAM (tăng tốc `1,24×` từ 1 lên 4 lõi), chưa kiểm chứng trên cụm Spark/ClickHouse phân tán nhiều node.
5. **Cấu hình và kiểm đếm sự kiện.** Một mục cấu hình sai làm dừng cả lần nạp, kể cả với repository hợp lệ (`TC-14`). Để kiểm chứng `TC-13`, cần ghi lại số dòng sau lọc trước khi phát và đối chiếu riêng với số sự kiện `file_change` nhận được.

## 5.2. Hướng phát triển tương lai

1. **Hoàn thiện xử lý diff và đổi tên (`FR-04`):** Bổ sung phát hiện thay đổi chỉ khoảng trắng (`git diff -w` hoặc phân tích patch) và theo dõi ánh xạ `rename` trong parser để nối liên tục chuỗi `loc_after` và lịch sử rủi ro của tệp.
2. **Mở rộng độ đo xã hội – kỹ thuật (`Self Churn` và `Interactive Churn`):** Khai thác cột `churn_type` đã dự phòng sẵn trong schema `file_changes` kết hợp `git blame` / thuật toán SZZ để phân biệt thay đổi do cùng tác giả hay khác tác giả, phục vụ phát hiện điểm nóng bảo mật.
3. **Nâng cao chất lượng mô hình và kiểm thử dài hạn:** Hoàn thành bộ ~200 commit gán nhãn thủ công để hiệu chỉnh `ML-01`, chạy soak test streaming liên tục ≥ 2 giờ có bật RocksDB State Store, và kiểm chứng khả năng hiệu chuẩn xác suất của mô hình rủi ro.
4. **Hoàn thiện đóng gói và tương tác thời gian thực:** Bổ sung profile `streaming` (Spark), `api` và `frontend` vào `deploy/docker-compose.yml` để triển khai một lệnh; bổ sung cơ chế đẩy cập nhật tức thời qua WebSocket/SSE và điều phối chạy định kỳ tự động (cron/scheduler) cho luồng cập nhật gia tăng.

# TÀI LIỆU THAM KHẢO

**Tài liệu tiếng Anh**

\[1\] Apache Software Foundation, *Apache Kafka Documentation*. https://kafka.apache.org/documentation.

\[2\] Apache Software Foundation, *Apache Spark MLlib – Classification and Regression*. https://spark.apache.org/docs/latest/ml-classification-regression.html.

\[3\] Apache Software Foundation, *Structured Streaming Programming Guide*. https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html

\[4\] ClickHouse, Inc., *ClickHouse Documentation*. https://clickhouse.com/docs.

\[5\] Git Documentation, *git-log*. https://git-scm.com/docs/git-log

\[6\] Hassan, A. E. (2009), “Predicting Faults Using the Complexity of Code Changes”, *Proceedings of the 31st International Conference on Software Engineering (ICSE)*. https://sailresearch.github.io/sail-website/data/pdfs/ICSE2009_PredictingFaultsUsingTheComplexityOfCodeChanges.pdf

\[7\] IEEE Std 830-1998, *IEEE Recommended Practice for Software Requirements Specifications*.

\[8\] Meneely, A., Williams, L. và cộng sự, “When a Patch Goes Bad: Exploring the Properties of Vulnerability-Contributing Commits”. https://www.researchgate.net/publication/261464433_When_a_Patch_Goes_Bad_Exploring_the_Properties_of_Vulnerability-Contributing_Commits

\[9\] Meta Platforms, *React Documentation*. https://react.dev

\[10\] Nagappan, N., Ball, T. (2005), “Use of Relative Code Churn Measures to Predict System Defect Density”, *Proceedings of the 27th International Conference on Software Engineering (ICSE)*. https://www.microsoft.com/en-us/research/wp-content/uploads/2016/02/icse05churn.pdf.

\[11\] Ramírez, S., *FastAPI Documentation*. https://fastapi.tiangolo.com/.

\[12\] Shannon, C. E. (1948), “A Mathematical Theory of Communication”, *Bell System Technical Journal*, 27(3), pp. 379–423.

\[13\] Śliwerski, J., Zimmermann, T., Zeller, A. (2005), “When Do Changes Induce Fixes?”, *Proceedings of the International Workshop on Mining Software Repositories (MSR)*.

\[14\] Spadini, D., Aniche, M., Bacchelli, A. (2018), “PyDriller: Python Framework for Mining Software Repositories”, *Proceedings of ESEC/FSE*; và PyDriller Documentation, https://pydriller.readthedocs.io
