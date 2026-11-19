```diff
diff --git a/docs/Phan_tich_thiet_ke_he_thong.md b/docs/Phan_tich_thiet_ke_he_thong.md
index 028b9ab..307284f 100644
--- a/docs/Phan_tich_thiet_ke_he_thong.md
+++ b/docs/Phan_tich_thiet_ke_he_thong.md
@@ -59,7 +59,7 @@ Em xin chân thành cảm ơn ThS. Đinh Thị Mỹ Cảnh đã tận tình hư
   - [2.3. Kiến trúc hệ thống](#23-kiến-trúc-hệ-thống)
     - [2.3.1. Kiến trúc tổng quan](#231-kiến-trúc-tổng-quan)
     - [2.3.2. Mô hình xử lý luồng với Spark Structured Streaming](#232-mô-hình-xử-lý-luồng-với-spark-structured-streaming)
-    - [2.3.3. Khử trùng lặp hai lớp và cập nhật gia tăng](#233-khử-trùng-lặp-hai-lớp-và-cập-nhật-gia-tăng)
+    - [2.3.3. Khử trùng lặp và kiểm soát tính idempotent khi cập nhật](#233-khử-trùng-lặp-và-kiểm-soát-tính-idempotent-khi-cập-nhật)
   - [2.4. Thiết kế cơ sở dữ liệu](#24-thiết-kế-cơ-sở-dữ-liệu)
     - [2.4.1. Lược đồ thông điệp Kafka và bảng dữ liệu thô](#241-lược-đồ-thông-điệp-kafka-và-bảng-dữ-liệu-thô)
     - [2.4.2. Các bảng trong ClickHouse và quan hệ giữa chúng](#242-các-bảng-trong-clickhouse-và-quan-hệ-giữa-chúng)
@@ -176,7 +176,7 @@ Chất lượng phần mềm gắn chặt với cách mã nguồn thay đổi th
 
 .
 
-Hệ thống được thiết kế để thu thập lịch sử Git của khoảng 10–20 repository mã nguồn mở bằng git clone/git fetch, làm sạch dữ liệu (loại tệp nhị phân, thay đổi khoảng trắng, merge commit, tệp sinh tự động, tài khoản bot), truyền qua Apache Kafka, tính độ đo bằng Apache Spark Structured Streaming, lưu trữ trong ClickHouse (ReplacingMergeTree) và cung cấp kết quả qua API FastAPI cho dashboard React. Tệp mã nguồn được xếp hạng rủi ro bằng hồi quy logistic (Spark MLlib). Đặc tả yêu cầu được trình bày theo tinh thần IEEE 830 kèm Ma trận truy xuất yêu cầu (RTM).
+Hệ thống được thiết kế để thu thập lịch sử Git của khoảng 10–20 repository mã nguồn mở bằng git clone/git fetch, làm sạch dữ liệu (loại tệp nhị phân, thay đổi chỉ về khoảng trắng, merge commit, tệp sinh tự động và tài khoản bot), truyền qua Apache Kafka và xử lý bằng Apache Spark Structured Streaming. Kết quả phân tích được lưu trực tiếp vào ClickHouse để API FastAPI truy vấn và dashboard React hiển thị. Tệp mã nguồn được xếp hạng rủi ro bằng hồi quy logistic (Spark MLlib); nhãn commit sửa lỗi `is_bugfix` được tạo bằng quy trình phân loại văn bản theo hướng NLP/ML. Đặc tả yêu cầu được trình bày theo tinh thần IEEE 830 kèm Ma trận truy xuất yêu cầu (RTM).
 
 Kết quả đến thời điểm hiện tại: báo cáo trình bày phần phân tích yêu cầu, đặc tả (FR/NFR, RTM), kiến trúc, thiết kế cơ sở dữ liệu, thiết kế giao diện và kế hoạch kiểm thử. Phần cài đặt và thực nghiệm chưa được thực hiện nên chưa có kết quả đo.
 
@@ -194,7 +194,7 @@ Các hệ thống phần mềm hiện đại thay đổi liên tục trong suố
 
 Hiện nay, các công cụ thống kê trên GitHub chủ yếu dừng ở mức đếm số commit hoặc số dòng mã thay đổi. Cách đếm này thiếu ngữ cảnh về kích thước tệp, về việc ai là người sửa mã của ai và về mức độ phân tán của các thay đổi. Trong khi đó, nhiều nghiên cứu kỹ nghệ phần mềm đã chứng minh một số độ đo có tương quan mạnh với mật độ lỗi, như Code Churn tương đối \[10\], Interactive Churn \[8\] và Entropy của sự thay đổi mã nguồn \[6\]. Các độ đo này chưa được tích hợp thành một ứng dụng web trực quan, có khả năng xử lý lượng dữ liệu lớn và hiển thị gần thời gian thực.
 
-Dữ liệu lịch sử thay đổi mã nguồn có đủ đặc trưng của dữ liệu lớn: khối lượng lớn, phát sinh liên tục, đa dạng về định dạng, chứa nhiều nhiễu và bản ghi trùng lặp. Đây là bài toán phù hợp để áp dụng Apache Kafka, Apache Spark và ClickHouse. Đồng thời, đề tài là cơ hội áp dụng đầy đủ quy trình phát triển phần mềm: đặc tả yêu cầu, thiết kế kiến trúc hướng sự kiện, xây dựng, kiểm thử và truy vết yêu cầu. Từ những lý do trên, đề tài “Xây dựng ứng dụng phân tích hoạt động và biến động mã nguồn” được chọn nhằm cung cấp một công cụ hỗ trợ đánh giá rủi ro phần mềm dựa trên dữ liệu lịch sử thay đổi mã nguồn.
+Dữ liệu lịch sử thay đổi mã nguồn có các đặc trưng phù hợp để khảo sát bài toán dữ liệu lớn: khối lượng tích lũy đáng kể, phát sinh theo thời gian, đa dạng về định dạng, chứa nhiễu và có thể xuất hiện bản ghi trùng lặp. Vì vậy, đề tài sử dụng Apache Kafka cho luồng thu thập, trung chuyển và xử lý; ClickHouse làm hệ quản trị lưu trữ và phục vụ truy vấn phân tích. Bên cạnh đó, đề tài áp dụng quy trình phát triển phần mềm gồm đặc tả yêu cầu, thiết kế kiến trúc, xây dựng, kiểm thử và truy vết yêu cầu. Từ những lý do trên, đề tài “Xây dựng ứng dụng phân tích hoạt động và biến động mã nguồn” được chọn nhằm cung cấp công cụ hỗ trợ đánh giá rủi ro phần mềm dựa trên lịch sử thay đổi mã nguồn.
 
 ### 1.1.2. Mục tiêu đề tài
 
@@ -222,9 +222,9 @@ Mục đích của việc phân tích biến động mã nguồn là hỗ trợ
 
 ### 1.1.3. Đối tượng và phạm vi nghiên cứu
 
-**Đối tượng nghiên cứu:** dữ liệu lịch sử thay đổi mã nguồn và hoạt động của các repository trên GitHub (commit cùng tác giả, thời điểm và tệp thay đổi); các độ đo biến động mã nguồn (Code Churn tuyệt đối và tương đối, Entropy của sự thay đổi); các công nghệ xử lý dữ liệu lớn dùng trong hệ thống (Apache Kafka, Apache Spark, ClickHouse); người dùng của hệ thống (nhà phát triển, quản lý dự án, chuyên gia bảo mật).
+**Đối tượng nghiên cứu:** dữ liệu lịch sử thay đổi mã nguồn và hoạt động của các repository trên GitHub (commit cùng tác giả, thời điểm và tệp thay đổi); các độ đo biến động mã nguồn (Code Churn tuyệt đối và tương đối, Entropy của sự thay đổi); kiến trúc phần mềm và các công nghệ sử dụng trong hệ thống (Apache Kafka, Apache Spark, ClickHouse); người dùng của hệ thống (nhà phát triển, quản lý dự án, chuyên gia bảo mật).
 
-**Phạm vi nghiên cứu:** thiết kế và xây dựng ứng dụng web với các chức năng thu thập dữ liệu, xử lý và tính toán độ đo, lưu trữ và truy vấn phân tích, trực quan hóa trên dashboard gần thời gian thực. Về dữ liệu, hệ thống theo dõi khoảng 10–20 repository mã nguồn mở phổ biến (ví dụ React, FastAPI, ClickHouse), lấy lịch sử bằng git clone/git fetch để phù hợp với tài nguyên phần cứng; không dùng GitHub API, không phân tích pull request và issue. Self Churn và Interactive Churn được nghiên cứu như hướng mở rộng, nằm ngoài phạm vi thực hiện.
+**Phạm vi nghiên cứu:** thiết kế ứng dụng web với các chức năng thu thập dữ liệu, xử lý và tính toán độ đo, lưu trữ và truy vấn phân tích, trực quan hóa trên dashboard. Hệ thống theo dõi khoảng 10–20 repository mã nguồn mở phổ biến (ví dụ React, FastAPI, ClickHouse), lấy lịch sử bằng git clone/git fetch để phù hợp tài nguyên phần cứng; không dùng GitHub API, không phân tích pull request và issue. PTTK và Big Data được phát triển chung kiến trúc, mã nguồn và cấu trúc dữ liệu cơ bản trong giai đoạn đầu. Khi xuất hiện phần không thể tiếp tục dùng chung, mã nguồn được sao chép thành hai dự án độc lập, mỗi dự án tự phát triển kiến trúc và lưu trữ riêng. Cấu trúc dữ liệu cơ bản ưu tiên theo định hướng Big Data và được duy trì tương thích thông qua hợp đồng dữ liệu chuẩn. Self Churn và Interactive Churn được nghiên cứu như hướng mở rộng, nằm ngoài phạm vi thực hiện.
 
 ### 1.1.4. Phương pháp nghiên cứu
 
@@ -301,7 +301,7 @@ $$
 
 Các đặc trưng $x_1, \ldots, x_k$ gồm Churn tương đối, tần suất churn, đóng góp vào Entropy, số tác giả và tần suất sửa lỗi gần đây; mỗi đặc trưng được đổi thành hạng phần trăm trong từng repository để repository lớn không lấn át repository nhỏ. Các hệ số $\beta$ do dữ liệu quyết định, không đặt tay. Đây là mô hình duy nhất, không tinh chỉnh siêu tham số, và luôn được so sánh với baseline là Churn tuyệt đối.
 
-Nhãn kiểm chứng là nhãn thay thế (proxy): một tệp được coi là “có lỗi” nếu bị chạm bởi commit sửa lỗi, nhận diện bằng từ khóa trong nội dung commit (ví dụ fix, bug). Đặc trưng được tính trên giai đoạn trước, nhãn lấy ở giai đoạn sau; hai cửa sổ thời gian tách riêng để tránh rò rỉ thông tin. Nhãn có nhiễu nên kết quả được diễn giải là xếp hạng rủi ro chứ không phải dự đoán lỗi chắc chắn.
+Nhãn kiểm chứng là nhãn thay thế (proxy): một tệp được coi là “có lỗi” nếu bị chạm bởi commit được phân loại là commit sửa lỗi. Việc xác định `is_bugfix` là quá trình xử lý nội dung commit message bằng pipeline NLP (Tokenizer, StopWordsRemover, HashingTF, IDF) và bộ phân loại Logistic Regression trong Spark ML. Từ khóa như `fix`, `bug` được dùng để tạo nhãn yếu ban đầu; kết quả cần được đối chiếu với một tập commit gán nhãn thủ công (dự kiến khoảng 200 commit) để đánh giá chất lượng. Vì nhãn proxy vẫn có thể nhiễu, kết quả được diễn giải là xếp hạng rủi ro chứ không phải dự đoán lỗi chắc chắn. Đặc trưng của một tuần chỉ được tính từ dữ liệu có trước thời điểm dự báo; nhãn kiểm chứng được xác định ở giai đoạn tương lai theo quy tắc chia thời gian, nhằm tránh rò rỉ thông tin.
 
 ### 1.2.5. Đặc trưng dữ liệu lớn của lịch sử thay đổi mã nguồn
 
@@ -311,9 +311,9 @@ Dữ liệu của đề tài thể hiện các đặc trưng của dữ liệu l
 
 | **Đặc trưng** | **Thể hiện trong đề tài**                                                                                                                                                     |
 |---------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
-| Volume        | Ước tính từ vài trăm nghìn đến vài triệu bản ghi cấp tệp với 10–20 repository, lưu dạng cột trong ClickHouse.                                                                 |
+| Volume        | Ước tính từ vài trăm nghìn đến vài triệu bản ghi cấp tệp với 10–20 repository; dữ liệu sau phân tích được chuẩn hóa theo schema để phục vụ lưu trữ và trao đổi giữa hai dự án. |
 | Velocity      | Commit mới được đẩy qua Kafka và xử lý bằng Spark Structured Streaming.                                                                                                       |
-| Variety       | Metadata bán cấu trúc (JSON); nhiều ngôn ngữ và loại tệp khác nhau.                                                                                                           |
+| Variety       | Metadata bán cấu trúc (JSON), commit message dạng văn bản và mã nguồn thuộc nhiều ngôn ngữ/loại tệp khác nhau. |
 | Veracity      | Nhiễu từ tệp nhị phân, thay đổi khoảng trắng, merge commit, tệp sinh tự động (lockfile, vendor), tài khoản bot (ví dụ dependabot) và bản ghi trùng khi nạp lại hoặc phát lại. |
 | Value         | Bảng xếp hạng rủi ro của tệp và chuỗi Entropy theo thời gian.                                                                                                                 |
 
@@ -348,10 +348,10 @@ Các công nghệ và công cụ được sử dụng trong đề tài được
 | 4       | Thu thập dữ liệu   | Git, PyDriller                    | Clone/fetch repository, trích xuất thay đổi theo tệp        |
 | 5       | Xử lý dữ liệu lớn  | Apache Kafka (KRaft)              | Trung chuyển luồng sự kiện mã nguồn                         |
 | 6       | Xử lý dữ liệu lớn  | Apache Spark Structured Streaming | Tính Churn, Entropy theo cửa sổ tuần; khử trùng lặp         |
-| 7       | Học máy            | Spark MLlib                       | Huấn luyện hồi quy logistic xếp hạng rủi ro                 |
-| 8       | Cơ sở dữ liệu      | ClickHouse                        | Lưu trữ cột (OLAP), ReplacingMergeTree, Materialized View   |
-| 9       | Công cụ hỗ trợ     | Docker Compose                    | Đóng gói và triển khai môi trường (profile core, streaming) |
-| 10      | Công cụ hỗ trợ     | Git/GitHub, Markdown              | Quản lý mã nguồn và tài liệu                                |
+| 7       | Học máy            | Spark MLlib                       | NLP phân loại `is_bugfix` và hồi quy logistic xếp hạng rủi ro |
+| 9       | Cơ sở dữ liệu      | ClickHouse                        | Lớp phục vụ truy vấn OLAP                                  |
+| 10      | Công cụ hỗ trợ     | Docker Compose                    | Đóng gói và triển khai môi trường (profile core, streaming) |
+| 11      | Công cụ hỗ trợ     | Git/GitHub, Markdown              | Quản lý mã nguồn và tài liệu                                |
 
 ### 1.4.2. Công nghệ phát triển phía Front-end
 
@@ -363,17 +363,19 @@ FastAPI \[11\] là framework Python hỗ trợ lập trình bất đồng bộ v
 
 ### 1.4.4. Công nghệ xử lý dữ liệu lớn
 
-**Apache Kafka** \[1\] là message broker phân tán, được chạy ở chế độ KRaft (không cần Zookeeper). Một topic chứa cả lịch sử phát lại và commit mới; mỗi thông điệp là một bản ghi JSON (repo, commit, tệp) có đánh số phiên bản lược đồ.
+**Apache Kafka** \[1\] là message broker phân tán, được chạy ở chế độ KRaft (không cần Zookeeper). Một topic chứa dữ liệu lịch sử phát lại và commit mới; mỗi thông điệp là một bản ghi JSON (repo, commit, tệp) có đánh số phiên bản lược đồ.
 
-**Apache Spark Structured Streaming** \[3\] xử lý luồng có trạng thái với cửa sổ thời gian theo tuần và watermark. Theo mặc định, trạng thái được giữ trong bộ nhớ JVM; khi số tệp và số cửa sổ lớn, bộ nhớ heap phình to, Garbage Collection kéo dài và Spark Executor có thể bị sập do cạn kiệt bộ nhớ (OOM). RocksDB State Store lưu trạng thái ngoài heap và tràn xuống đĩa cục bộ khi vượt giới hạn bộ nhớ, nên được bật bằng cấu hình khi trạng thái lớn (tùy chọn).
+**Apache Spark Structured Streaming** \[3\] xử lý luồng có trạng thái, khử trùng lặp và tính các độ đo theo tuần. Với dữ liệu lịch sử, pipeline có thể chạy theo batch/replay; với commit mới, hệ thống tiếp tục nhận dữ liệu qua Kafka. Cách đóng batch theo tuần và xử lý dữ liệu đến muộn được ghi nhận trong tài liệu ghi chú kỹ thuật, chưa xem là quyết định triển khai cuối cùng.
+
+Vì xử lý có trạng thái, khi số tệp và số cửa sổ lớn, bộ nhớ heap có thể tăng cao, Garbage Collection kéo dài và Spark Executor có thể bị sập do OOM. RocksDB State Store lưu trạng thái ngoài heap và tràn xuống đĩa cục bộ khi vượt giới hạn bộ nhớ; cấu hình được chuẩn bị sẵn và chỉ bật khi số đo thực tế cho thấy cần thiết.
 
 ### 1.4.5. Hệ quản trị cơ sở dữ liệu ClickHouse
 
-ClickHouse \[4\] là hệ quản trị cơ sở dữ liệu phân tích dạng cột (OLAP), nén dữ liệu tốt và thực thi truy vấn theo cơ chế vector hóa, phù hợp dữ liệu chuỗi thời gian. Đề tài dùng bảng ReplacingMergeTree để loại bản ghi trùng theo khóa sắp xếp khi hợp nhất nền, và Materialized View để tổng hợp trước theo ngày. Vì việc gộp bản ghi trùng chỉ diễn ra khi hợp nhất nền, truy vấn đọc dùng FINAL hoặc argMax để thấy bản ghi mới nhất.
+ClickHouse \[4\] là hệ quản trị cơ sở dữ liệu phân tích dạng cột (OLAP), nén dữ liệu tốt và thực thi truy vấn theo cơ chế vector hóa, phù hợp dữ liệu chuỗi thời gian. Trong đồ án CNPM 1, ClickHouse là hệ quản trị lưu trữ và phục vụ truy vấn phân tích; Spark ghi kết quả xử lý vào ClickHouse theo schema đã thống nhất. Lược đồ gồm các bảng ReplacingMergeTree và Materialized View phục vụ tổng hợp theo ngày. ReplacingMergeTree chỉ hợp nhất phiên bản trùng trong quá trình merge nền; truy vấn cần FINAL hoặc argMax khi phải đọc phiên bản mới nhất. Materialized View xử lý dữ liệu tại thời điểm INSERT, do đó cơ chế cập nhật lại phải được thiết kế để tránh cộng lặp các phép tổng hợp.
 
 ### 1.4.6. Học máy với Spark MLlib
 
-Spark MLlib \[2\] cung cấp hồi quy logistic chạy phân tán. Mô hình được huấn luyện trong một job riêng trên bảng đặc trưng cấp tệp, học trên giai đoạn trước, đánh giá trên giai đoạn sau và so sánh với baseline Churn tuyệt đối.
+Spark MLlib \[2\] cung cấp các transformer xử lý văn bản và mô hình hồi quy logistic. Pipeline NLP được dùng để phân loại commit message thành `is_bugfix`; một mô hình hồi quy logistic khác được dùng để xếp hạng rủi ro tệp theo tuần. Hai bài toán có mục tiêu và dữ liệu đầu vào khác nhau, cần quản lý và đánh giá riêng. Mô hình xếp hạng rủi ro được huấn luyện trên giai đoạn trước, đánh giá trên giai đoạn sau và so sánh với baseline Churn tuyệt đối.
 
 ### 1.4.7. Các công cụ hỗ trợ
 
@@ -476,7 +478,7 @@ flowchart LR
 | FR-03  | Cập nhật commit mới   | Chạy git fetch định kỳ, chỉ xử lý các commit chưa có.                                                                                                                                                                                                                  | Cao         | UC-07                  |
 | FR-04  | Làm sạch dữ liệu      | Loại tệp nhị phân, thay đổi chỉ về khoảng trắng, merge commit, tệp sinh tự động (lockfile, vendor, node_modules, dist), tài khoản bot; gộp tệp đổi tên về một đường dẫn.                                                                                               | Cao         | UC-07                  |
 | FR-05  | Đẩy dữ liệu vào Kafka | Mỗi bản ghi (repo, commit, tệp) là một thông điệp JSON có số phiên bản lược đồ, gửi vào một topic.                                                                                                                                                                     | Cao         | UC-07                  |
-| FR-06  | Khử trùng lặp         | Loại bản ghi trùng theo khóa (repo, commit_hash, file_path) ở hai lớp: Spark và ClickHouse.                                                                                                                                                                            | Cao         | UC-07                  |
+| FR-06  | Khử trùng lặp         | Spark loại bản ghi trùng theo khóa (repo, commit_hash, file_path); luồng ghi vào ClickHouse phải kiểm soát việc ghi lặp, không dựa riêng vào ReplacingMergeTree. | Cao         | UC-07                  |
 | FR-07  | Tính Code Churn       | Tính Churn tuyệt đối, Churn tương đối, tỷ lệ xóa mã và tần suất churn theo (repo, tệp, tuần).                                                                                                                                                                          | Cao         | UC-03                  |
 | FR-08  | Tính Entropy          | Tính Entropy chuẩn hóa theo (repo, tuần); tuần chỉ có một tệp thay đổi được gán 0.                                                                                                                                                                                     | Cao         | UC-02                  |
 | FR-09  | Xếp hạng rủi ro       | Huấn luyện hồi quy logistic, chấm điểm rủi ro cho tệp theo tuần và so với baseline Churn tuyệt đối.                                                                                                                                                                    | Cao         | UC-01, UC-08           |
@@ -605,11 +607,11 @@ Ba use case tiêu biểu được đặc tả chi tiết dưới đây (Bảng 2
 <tr class="header">
 <th>Luồng thay thế</th>
 <th><p>1a. Không có commit mới: chờ chu kỳ tiếp theo.</p>
-<p>3a. Nạp lại cùng dữ liệu: bản ghi trùng bị loại, kết quả không đổi.</p></th>
+<p>3a. Phát lại hoặc xử lý lại cùng dữ liệu: Spark loại bản ghi trùng; luồng ghi ClickHouse phải áp dụng chính sách idempotency để không tạo bản ghi logic trùng hoặc cộng lặp Materialized View.</p>
 </tr>
 <tr class="odd">
 <th>Hậu điều kiện</th>
-<th>Dữ liệu trong ClickHouse phản ánh commit mới nhất, không có bản ghi trùng khóa sau khi hợp nhất.</th>
+<th>Dữ liệu phân tích được lưu trong ClickHouse và phục vụ truy vấn của hệ thống; cấu trúc dữ liệu cơ bản tuân theo hợp đồng dữ liệu chung.</th>
 </tr>
 <tr class="header">
 <th>Yêu cầu liên quan</th>
@@ -633,7 +635,7 @@ Các ngưỡng định lượng dưới đây là đề xuất ban đầu và đ
 | NFR-03 | Thời gian xử lý    | Một lần chạy đầy đủ trên tập dữ liệu mục tiêu dưới khoảng 30 phút.                                                                |
 | NFR-04 | Độ ổn định         | Pipeline hoạt động liên tục, không gặp lỗi tràn bộ nhớ (OOM).                                                                     |
 | NFR-05 | Tính đúng          | Độ đo khớp với kết quả tính độc lập (tính tay hoặc script riêng) trên repository nhỏ.                                             |
-| NFR-06 | Toàn vẹn dữ liệu   | Nạp lại hoặc phát lại dữ liệu không sinh bản ghi trùng khóa (repo, commit_hash, file_path).                                       |
+| NFR-06 | Toàn vẹn dữ liệu   | Nạp lại hoặc phát lại không tạo bản ghi logic trùng và không cộng lặp dữ liệu tổng hợp; phải được bảo đảm bởi deduplication và cơ chế ghi idempotent vào ClickHouse. |
 | NFR-07 | Giá trị xếp hạng   | Điểm rủi ro đạt precision@k cao hơn baseline Churn tuyệt đối, đánh giá bằng chia theo thời gian.                                  |
 | NFR-08 | Bảo trì            | Mã nguồn chia mô-đun ingestion, processing, storage, api, deploy; lược đồ dữ liệu có đánh số phiên bản; API có tài liệu OpenAPI.  |
 | NFR-09 | Triển khai         | Chạy được trên máy cá nhân hoặc máy chủ nhỏ bằng Docker Compose.                                                                  |
@@ -681,20 +683,22 @@ flowchart TB
         KFK["Apache Kafka (KRaft) – một topic<br/>lịch sử phát lại + commit mới"]
     end
     subgraph L3["Tầng tính toán (Processing)"]
-        SSS["Spark Structured Streaming<br/>dropDuplicates, cửa sổ tuần + watermark<br/>Churn, Entropy, đặc trưng<br/>(RocksDB state store – tùy chọn)"]
-        MLL["Spark MLlib (job riêng)<br/>hồi quy logistic<br/>điểm rủi ro của tệp"]
-        KQ["Kết quả: độ đo theo (repo, tệp, tuần)"]
-        SSS --> KQ
-        MLL --> KQ
+        SSS["Spark Structured Streaming<br/>dropDuplicates, cửa sổ tuần + watermark<br/>Churn, Entropy, đặc trưng"]
+        NLP["Spark MLlib – NLP<br/>phân loại commit is_bugfix"]
+        RISK["Spark MLlib – Risk Model<br/>hồi quy logistic xếp hạng tệp"]
+        SSS --> NLP
+        SSS --> RISK
     end
-    subgraph L4["Tầng lưu trữ và phục vụ (Storage & Serving)"]
-        CH["ClickHouse<br/>ReplacingMergeTree + Materialized View"]
+    subgraph L4["Lưu trữ và phục vụ truy vấn (PTTK)"]
+        CH["ClickHouse<br/>5 bảng phân tích + Materialized View"]
         API["API (FastAPI)<br/>GET /risk-ranking, /entropy, /health, ..."]
         DASH["Dashboard (React)<br/>Entropy, Churn, commit, xếp hạng rủi ro"]
         CH --> API --> DASH
     end
     ING --> KFK --> SSS
-    KQ --> CH
+    SSS --> CH
+    NLP --> CH
+    RISK --> CH

 

 ***Hình 2.2. Kiến trúc tổng quan của hệ thống***
@@ -707,14 +711,15 @@ Các thành phần giao tiếp với nhau như Bảng 2.9.
 |-------------------------|----------------------------|----------------------------------------------------|
 | Ingestion Service       | Kafka                      | Kafka producer, thông điệp JSON có schema_version  |
 | Kafka                   | Spark Structured Streaming | Nguồn dữ liệu Kafka của Structured Streaming       |
-| Spark                   | ClickHouse                 | Ghi theo lô vào các bảng ReplacingMergeTree        |
-| Spark MLlib (job riêng) | ClickHouse                 | Đọc bảng đặc trưng, ghi điểm rủi ro vào bảng riêng |
+| Spark Structured Streaming / Spark MLlib | ClickHouse | Ghi dữ liệu cấp tệp, nhãn `is_bugfix` và kết quả phân tích theo schema đã thống nhất |
 | FastAPI                 | ClickHouse                 | Truy vấn đọc qua client của ClickHouse             |
 | Dashboard (React)       | FastAPI                    | HTTP REST, dữ liệu JSON, làm mới định kỳ           |
 
 ### 2.3.2. Mô hình xử lý luồng với Spark Structured Streaming
 
-Spark đọc luồng bản ghi từ Kafka, nhóm theo cửa sổ thời gian tuần và theo (repo, tệp) để tính Churn; nhóm theo (repo, tuần) để tính Entropy chuẩn hóa. Watermark được dùng để giới hạn thời gian giữ trạng thái cho dữ liệu đến muộn. Vì xử lý có trạng thái, khi số lượng tệp và cửa sổ lớn, trạng thái mặc định trong bộ nhớ JVM có thể gây lỗi OOM; do đó cấu hình RocksDB State Store được chuẩn bị sẵn và bật khi cần:
+Spark đọc luồng bản ghi từ Kafka, nhóm theo cửa sổ thời gian tuần và theo (repo, tệp) để tính Churn; nhóm theo (repo, tuần) để tính Entropy chuẩn hóa. Watermark được dùng để kiểm soát trạng thái theo thời gian sự kiện của commit. Phương án mô phỏng realtime đang được nghiên cứu là duyệt commit đã sắp xếp theo thời gian tạo, ghi dữ liệu vào folder theo tuần và đóng batch tuần trước khi phát hiện commit thuộc tuần mới. Phương án này cùng các trường hợp commit đến muộn, đóng batch cuối và phục hồi khi xử lý lỗi được ghi trong `ghi_chu_ky_thuat.md`; chưa xem là cơ chế triển khai cuối cùng.
+
+Vì xử lý có trạng thái, khi số lượng tệp và cửa sổ lớn, trạng thái mặc định trong bộ nhớ JVM có thể gây lỗi OOM; do đó cấu hình RocksDB State Store được chuẩn bị sẵn và bật khi cần:
 
 > spark.sql.streaming.stateStore.providerClass=
 >
@@ -735,17 +740,17 @@ Vì máy phát triển chỉ có 16 GB RAM và phải chạy đồng thời Kafk
 | Trạng thái Spark phình to                   | Executor bị sập (OOM), Garbage Collection kéo dài, độ trễ batch tăng      | Bật RocksDB State Store; thu hẹp watermark để giải phóng trạng thái sớm; tăng số partition; giảm số repository xử lý đồng thời                                             |
 | Không đủ RAM khi chạy đồng thời các dịch vụ | Container bị dừng, hệ thống chậm                                          | Chạy theo profile (core trước, streaming sau); giới hạn bộ nhớ từng container; giảm số repository hoặc khoảng lịch sử; xử lý lịch sử cũ theo lô (batch) thay cho streaming |
 | Kafka tồn đọng thông điệp                   | Độ trễ cập nhật vượt 5 phút                                               | Giảm tốc độ gửi của ingestion; tăng số partition; sau khi khởi động lại, xử lý tiếp từ vị trí đã lưu (checkpoint)                                                          |
-| Thông điệp trùng lặp hoặc nạp lại           | Số bản ghi tăng bất thường                                                | Dựa vào dropDuplicates và ReplacingMergeTree; truy vấn bằng FINAL; chạy OPTIMIZE khi cần                                                                                   |
-| Spark job dừng giữa chừng                   | Pipeline ngừng cập nhật                                                   | Khởi động lại từ checkpoint; việc ghi vào ClickHouse không sinh bản ghi trùng nên chạy lại an toàn                                                                         |
+| Thông điệp trùng lặp hoặc ghi lại           | Số bản ghi/tổng hợp tăng bất thường                                        | Deduplicate ở Spark; luồng ghi ClickHouse cần cơ chế idempotent hoặc chiến lược thay thế phạm vi dữ liệu; ReplacingMergeTree chỉ chọn phiên bản khi merge nền |
+| Spark job dừng giữa chừng                   | Pipeline ngừng cập nhật                                                   | Khởi động lại từ checkpoint; phải kiểm tra khả năng ghi tiếp vào ClickHouse theo batch/phạm vi xác định để tránh nạp lặp, không mặc định ClickHouse tự bảo đảm exactly-once |
 | Dữ liệu nhiễu làm sai độ đo                 | Một số tệp có Churn lớn bất thường (tệp sinh tự động, thay đổi hàng loạt) | Bổ sung quy tắc loại trừ vào bộ lọc và tính lại các tuần bị ảnh hưởng                                                                                                      |
 | Truy vấn dashboard chậm hơn 100 ms          | p95 vượt ngưỡng                                                           | Truy vấn bảng tổng hợp trước; kiểm tra khóa sắp xếp; chỉ chọn các cột cần thiết; hạn chế dùng FINAL trên bảng lớn                                                          |
-| Nhãn is_bugfix nhiễu làm mô hình kém        | precision@k không vượt baseline                                           | Báo cáo trung thực kết quả; thử bổ sung từ khóa nhận diện; ghi nhận là hạn chế (mục 5.1)                                                                                   |
+| Nhãn is_bugfix nhiễu làm mô hình kém        | Kết quả phân loại lệch so với tập kiểm tra thủ công                         | Đánh giá precision/recall/F1 trên tập gán nhãn thủ công; rà soát nhãn yếu và pipeline NLP; ghi nhận giới hạn của nhãn proxy |
 
-### 2.3.3. Khử trùng lặp hai lớp và cập nhật gia tăng
+### 2.3.3. Khử trùng lặp và kiểm soát tính idempotent khi cập nhật
 
-Thông điệp Kafka có thể đến lặp do nạp lại hoặc phát lại, nên hệ thống khử trùng lặp hai lớp: (1) dropDuplicates trong Spark theo khóa (repo, commit_hash, file_path); (2) bảng ReplacingMergeTree trong ClickHouse giữ bản ghi có updated_at mới nhất cho mỗi khóa. Vì ReplacingMergeTree chỉ gộp bản ghi trùng khi hợp nhất nền, các truy vấn đọc dùng FINAL hoặc argMax để luôn thấy bản ghi mới nhất.
+Thông điệp Kafka có thể đến lặp do phát lại hoặc khởi động lại pipeline. Spark thực hiện `dropDuplicates` theo khóa `(repo, commit_hash, file_path)` trước khi ghi dữ liệu cấp tệp vào ClickHouse. `ReplacingMergeTree(updated_at)` là cơ chế chọn phiên bản mới nhất khi merge nền, không phải ràng buộc duy nhất tức thời và không thay thế deduplication ở Spark.
 
-Khi có commit mới, chỉ các tổ hợp (repo, tệp, tuần) bị ảnh hưởng được tính lại và ghi bản ghi mới thay bản cũ, tránh tính lại toàn bộ lịch sử. Lưu ý Materialized View kích hoạt tại thời điểm chèn dữ liệu nên không tự khử trùng lặp; do đó mọi lần nạp phải đi qua lớp dropDuplicates trước khi ghi.
+Khi có commit mới, chỉ các tổ hợp `(repo, file_path, week_start)` bị ảnh hưởng được tính lại. Tuy nhiên, việc ghi lại một bản ghi vào bảng nguồn ClickHouse có thể kích hoạt Materialized View thêm lần nữa; MV không tự biết bản ghi đó là bản thay thế và có thể cộng lặp `added`/`deleted`. Vì vậy, không được kết luận rằng `dropDuplicates` ở Spark cộng với `ReplacingMergeTree` tự động làm cho mọi lần replay/nạp lại an toàn. Luồng ghi ClickHouse phải có chiến lược idempotency riêng (ví dụ staging rồi thay thế phạm vi dữ liệu xác định hoặc thiết kế aggregate có thể tái tạo); phương án cụ thể được ghi trong tài liệu ghi chú kỹ thuật và chốt trước khi triển khai.
 
 ## 2.4. Thiết kế cơ sở dữ liệu
 
@@ -755,20 +760,21 @@ Một bản ghi tương ứng với một tệp bị thay đổi trong một com
 
 ***Bảng 2.11. Các trường của bản ghi cấp tệp (thông điệp Kafka và bảng file_changes)***
 
-| **Trường**                                | **Ý nghĩa**                                                                |
-|-------------------------------------------|----------------------------------------------------------------------------|
-| repo (owner/name), commit_hash, file_path | Khóa của bản ghi                                                           |
-| committed_at                              | Thời điểm commit                                                           |
-| author_name, author_email                 | Tác giả của commit                                                         |
-| added_lines, deleted_lines                | Số dòng thêm và xóa sau khi lọc nhiễu                                      |
-| loc_after                                 | Số dòng của tệp sau commit, dùng cho Churn tương đối                       |
-| is_bugfix                                 | Cờ commit sửa lỗi (nhận diện từ nội dung commit), dùng làm nhãn kiểm chứng |
-| churn_type                                | Dành sẵn cho Self/Interactive Churn, để trống trong đồ án này              |
-| schema_version, updated_at                | Phiên bản lược đồ và thời điểm ghi (dùng chọn bản ghi mới nhất)            |
+| **Trường**                                | **Ý nghĩa**                                                                                                           |
+|-------------------------------------------|-----------------------------------------------------------------------------------------------------------------------|
+| `repo`, `commit_hash`, `file_path`         | Khóa logic của một tệp trong một commit; `repo` có dạng `owner/name`, `file_path` đã chuẩn hóa theo quy tắc ingestion |
+| `committed_at`                             | Thời điểm commit trong Git; chuẩn hóa UTC và dùng xác định tuần                                                   |
+| `author_name`, `author_email`              | Tên hiển thị và định danh tác giả; dùng `author_email` để nhóm/đếm, không hiển thị email trên giao diện              |
+| `added_lines`, `deleted_lines`             | Số dòng thêm và xóa sau khi áp dụng bộ lọc nhiễu; là số nguyên không âm                                             |
+| `loc_after`                                | Ước lượng LOC sau commit; tính theo thứ tự lịch sử commit tại ingestion, không theo thứ tự Kafka nhận thông điệp   |
+| `is_bugfix`                                | Kết quả phân loại commit sửa lỗi bằng pipeline NLP/ML; là nhãn proxy có nhiễu, không phải ground truth              |
+| `churn_type`                               | Dự phòng Self/Interactive Churn; để trống trong phạm vi đồ án                                                      |
+| `schema_version`                           | Phiên bản schema của thông điệp Kafka                                                                               |
+| `updated_at`                                | Thời điểm ghi/cập nhật; dùng `DateTime64(3)` theo UTC khi triển khai ClickHouse                                     |
 
 ### 2.4.2. Các bảng trong ClickHouse và quan hệ giữa chúng
 
-Lược đồ gồm năm bảng (Hình 2.3, Bảng 2.12). Khóa sắp xếp của file_changes gồm đủ bộ ba khóa nên ReplacingMergeTree loại được bản ghi trùng. Điểm rủi ro được tách sang bảng file_week_risk riêng vì do job MLlib ghi, tránh việc hai tiến trình cùng ghi một khóa làm bản ghi sau ghi đè mất các cột do bản ghi trước ghi.
+Lược đồ ClickHouse gồm năm bảng phân tích (Hình 2.3, Bảng 2.12), nhận dữ liệu trực tiếp từ pipeline xử lý. Các khóa dưới đây là khóa logic/khóa sắp xếp `ORDER BY`, không phải khóa ngoại được ClickHouse cưỡng chế. `file_changes` dùng khóa `(repo, commit_hash, file_path)`; các bảng tổng hợp dùng khóa theo repository, tuần/ngày và tệp/tác giả tương ứng. Điểm rủi ro được tách sang `file_week_risk` để tách quyền ghi kết quả mô hình khỏi bảng đặc trưng `file_week_metrics`.
 
 ```mermaid
 erDiagram
@@ -782,10 +788,10 @@ erDiagram
         int added_lines
         int deleted_lines
         int loc_after
-        int is_bugfix
+        bool is_bugfix
         string churn_type
         int schema_version
-        datetime updated_at
+        datetime64_3 updated_at
     }
     file_week_metrics {
         string repo PK
@@ -797,7 +803,7 @@ erDiagram
         int churn_count
         int n_authors
         float entropy_contrib
-        datetime updated_at
+        datetime64_3 updated_at
     }
     file_week_risk {
         string repo PK
@@ -805,7 +811,7 @@ erDiagram
         string file_path PK
         float risk_score
         string model_version
-        datetime updated_at
+        datetime64_3 updated_at
     }
     repo_week_entropy {
         string repo PK
@@ -813,12 +819,13 @@ erDiagram
         int n_files
         int total_churn
         float entropy_norm
-        datetime updated_at
+        datetime64_3 updated_at
     }
     daily_activity {
         string repo PK
         date day PK
-        string author_name PK
+        string author_email PK
+        string author_name
         int commits
         int added
         int deleted
@@ -829,7 +836,7 @@ erDiagram
     file_week_metrics ||--|| file_week_risk : "1–1 theo (repo, tệp, tuần)"

-> *Chú thích:* PK là khóa sắp xếp (ORDER BY); ReplacingMergeTree loại bản ghi trùng khóa và giữ bản ghi có updated_at mới nhất. Quan hệ giữa các bảng là quan hệ logic, vì ClickHouse không có khóa ngoại.
+> *Chú thích:* PK trong sơ đồ biểu thị khóa logic/khóa sắp xếp (`ORDER BY`), không phải ràng buộc khóa chính/khóa ngoại được ClickHouse thực thi. `file_changes`: `(repo, commit_hash, file_path)`; `file_week_metrics` và `file_week_risk`: `(repo, week_start, file_path)`; `repo_week_entropy`: `(repo, week_start)`; `daily_activity`: `(repo, day, author_email)`. `ReplacingMergeTree(updated_at)` chọn phiên bản mới nhất khi merge nền, không bảo đảm loại trùng tức thời.
 
 ***Hình 2.3. Sơ đồ quan hệ giữa các bảng trong ClickHouse***
 
@@ -837,21 +844,31 @@ erDiagram
 
 | **Bảng**          | **Engine**                                   | **Vai trò**                                                                                                |
 |-------------------|----------------------------------------------|------------------------------------------------------------------------------------------------------------|
-| file_changes      | ReplacingMergeTree(updated_at)               | Dữ liệu cấp tệp đã làm sạch, nguồn cho mọi tính toán; phân vùng theo tháng của committed_at                |
-| file_week_metrics | ReplacingMergeTree(updated_at)               | Churn tuyệt đối, tương đối, tỷ lệ xóa, tần suất churn, số tác giả, đóng góp Entropy theo (repo, tệp, tuần) |
-| file_week_risk    | ReplacingMergeTree(updated_at)               | Điểm rủi ro và phiên bản mô hình theo (repo, tệp, tuần)                                                    |
-| repo_week_entropy | ReplacingMergeTree(updated_at)               | Entropy chuẩn hóa theo (repo, tuần)                                                                        |
-| daily_activity    | AggregatingMergeTree (qua Materialized View) | Số commit và số dòng thêm/xóa theo ngày và theo tác giả, phục vụ biểu đồ hoạt động                         |
+| file_changes      | ReplacingMergeTree(updated_at)               | Bản ghi thay đổi cấp tệp đã làm sạch; khóa `(repo, commit_hash, file_path)`, phân vùng tháng theo `committed_at` |
+| file_week_metrics | ReplacingMergeTree(updated_at)               | Churn, delete ratio, churn count, số tác giả và entropy contribution theo `(repo, week_start, file_path)`   |
+| file_week_risk    | ReplacingMergeTree(updated_at)               | `risk_score` và `model_version` theo `(repo, week_start, file_path)`                                        |
+| repo_week_entropy | ReplacingMergeTree(updated_at)               | `n_files`, `total_churn`, `entropy_norm` theo `(repo, week_start)`                                           |
+| daily_activity    | AggregatingMergeTree (qua Materialized View) | Hoạt động theo `(repo, day, author_email)`; kiểu aggregate state chi tiết để mở khi triển khai (DB-04)      |
+
+Quy ước schema theo bản mô tả thiết kế CSDL tham khảo:
+
+- `week_start` là ngày thứ Hai của tuần chứa `committed_at` (`toMonday`); thời gian lưu theo UTC.
+- Các trường tỷ lệ/điểm `churn_rel`, `delete_ratio`, `entropy_norm` và `risk_score` dùng kiểu Float theo thang 0–1; `1.0` tương ứng 100%. `entropy_contrib` là thành phần Entropy, không mặc định là phần trăm.
+- `n_authors` đếm distinct `author_email`; `author_name` chỉ dùng hiển thị. Khóa logic `daily_activity` là `(repo, day, author_email)`.
+- `repo_week_entropy.n_files` đếm số `file_path` khác nhau tham gia phép tính; `total_churn` là tổng `churn_abs` của các tệp đó và phải được giữ nhất quán với `file_week_metrics`.
+- `recent_bugfix_frequency` là đặc trưng được tính trong Spark MLlib từ lịch sử, không thêm thành cột riêng vào `file_week_metrics` (DB-01).
+- `file_week_risk` lưu `risk_score`, `model_version` và `updated_at`; `risk_score` nằm trong miền 0–1 nhưng không mặc định là xác suất lỗi đã hiệu chuẩn. Hệ số/artifact mô hình ưu tiên lưu ngoài ClickHouse; nơi lưu cụ thể và convention versioning còn cần chốt (DB-02).
+- Các lựa chọn chưa chốt về kiểu aggregate state, cách chọn `author_name`, định nghĩa `delete_ratio`, `churn_count`, `churn_rel` khi `loc_after = 0`, Entropy khi tuần không có tệp thay đổi và convention `model_version` được quản lý trong `ghi_chu_ky_thuat.md`; không xem các lựa chọn này là quyết định đã hoàn tất.
 
 Qua rà soát lược đồ, các điểm sau được lưu ý khi thiết kế:
 
-- Thời điểm ghi updated_at dùng kiểu DateTime64(3) (độ chính xác mili giây); nếu dùng giây, hai lần ghi cùng khóa trong cùng một giây khiến ReplacingMergeTree không xác định được bản ghi mới hơn.
+- Thời điểm ghi `updated_at` dùng kiểu DateTime64(3) (độ chính xác mili giây); nếu dùng giây, hai lần ghi cùng khóa trong cùng một giây khiến ReplacingMergeTree không xác định được bản ghi mới hơn.
 
 - Materialized View chỉ chạy tại thời điểm chèn dữ liệu: số commit dùng uniqExact nên nạp lặp không làm sai, nhưng tổng số dòng thêm/xóa sẽ bị cộng lặp nếu bản ghi trùng lọt qua; vì vậy mọi lần nạp phải đi qua dropDuplicates và bản ghi bị thay thế không được ghi lại vào bảng nguồn.
 
-- Thời gian lưu theo UTC; tuần bắt đầu vào thứ Hai (toMonday); tuần được xác định theo thời điểm commit.
+- Thời gian lưu theo UTC; tuần bắt đầu vào thứ Hai (`toMonday`) và được xác định theo `committed_at`.
 
-- Tác giả được định danh theo email để tránh đếm một người nhiều lần khi tên hiển thị khác nhau; email là dữ liệu cá nhân nên chỉ dùng để nhóm và không hiển thị trên giao diện.
+- Tác giả được định danh theo `author_email` để tránh đếm một người nhiều lần khi tên hiển thị khác nhau; email chỉ dùng để nhóm/đếm và không hiển thị trên giao diện.
 
 - Số dòng loc_after phải được tính theo đúng thứ tự commit trong lịch sử Git ngay tại ingestion; không tính sau khi dữ liệu đã đi qua Kafka vì thứ tự đến có thể bị đảo.
 
@@ -981,7 +998,7 @@ Mã nguồn được chia thành các thư mục tách biệt theo trách nhiệ
 >
 > ├── processing/ \# Spark: Churn, Entropy, khử trùng lặp; job MLlib
 >
-> ├── storage/ \# lược đồ và script khởi tạo bảng ClickHouse
+> ├── storage/ \# schema dữ liệu, DDL ClickHouse và Materialized View
 >
 > ├── api/ \# FastAPI
 >
@@ -999,7 +1016,7 @@ Mã nguồn được chia thành các thư mục tách biệt theo trách nhiệ
 |-------------|----------------------------------------------------------------------------------------|
 | ingestion   | Dịch vụ thu thập: đọc lịch sử Git, lọc nhiễu, đóng gói JSON và gửi vào Kafka.          |
 | processing  | Các tác vụ Spark: khử trùng lặp, tính Churn, Entropy; job huấn luyện hồi quy logistic. |
-| storage     | Lược đồ ClickHouse (bảng, Materialized View) và script khởi tạo.                       |
+| storage     | Quy ước schema dữ liệu và DDL ClickHouse (bảng, Materialized View).                     |
 | api         | API đọc dữ liệu (FastAPI) và tài liệu OpenAPI tự sinh.                                 |
 | frontend    | Giao diện dashboard (React, TypeScript).                                               |
 | deploy      | Tệp Docker Compose chia profile core và streaming.                                     |
@@ -1014,7 +1031,7 @@ Hệ thống được triển khai thử nghiệm trên một máy cá nhân ch
 
 ### 3.4.1. Tính độ đo bằng Spark Structured Streaming
 
-Spark đọc topic Kafka, phân tích JSON theo lược đồ có phiên bản, gọi dropDuplicates theo khóa (repo, commit_hash, file_path), rồi tính theo cửa sổ tuần: Churn tuyệt đối, Churn tương đối (công thức 1.2), tỷ lệ xóa, tần suất churn và Entropy chuẩn hóa theo (repo, tuần) (công thức 1.3 đến 1.5). Kết quả được ghi vào bảng file_week_metrics và repo_week_entropy. Job MLlib riêng đọc bảng đặc trưng, huấn luyện hồi quy logistic và ghi điểm rủi ro vào bảng file_week_risk.
+Spark đọc topic Kafka, phân tích JSON theo schema có phiên bản và `dropDuplicates` theo khóa `(repo, commit_hash, file_path)`. Spark tính Churn, Entropy, các đặc trưng và kết quả ML, sau đó ghi dữ liệu cấp tệp cùng kết quả phân tích trực tiếp vào ClickHouse để API truy vấn. `recent_bugfix_frequency` được tính trong Spark MLlib từ dữ liệu lịch sử, không lưu thành cột riêng trong `file_week_metrics` theo DB-01. Các điểm chưa chốt về scoring, artifact và tính idempotent được liệt kê trong `ghi_chu_ky_thuat.md`.
 
 ### 3.4.2. API đọc dữ liệu
```