# **Thuyết minh đề tài cuối kỳ – Môn Phân tích dữ liệu lớn**

**Đề tài:** Hệ thống phân tích biến động mã nguồn và chấm điểm rủi ro lỗi theo tuần

Sinh viên: Bùi Thế Sơn · MSSV 4651190020 · Kỹ Thuật Phần Mềm, Khóa 46 · Trường Đại học Quy Nhơn · Quy Nhơn, tháng 11 năm 2026

## **I. Mô tả bài toán**

**Bối cảnh.** Lỗi phần mềm thường tập trung ở những tệp bị thay đổi nhiều và thay đổi phân tán. Các thống kê sẵn có trên GitHub chỉ đếm commit hoặc số dòng, thiếu ngữ cảnh về kích thước tệp và lịch sử thay đổi. Tính các độ đo giàu ngữ cảnh (Code Churn tương đối, Entropy của thay đổi) trên lịch sử nhiều repo lớn đòi hỏi xử lý hàng triệu bản ghi cấp tệp theo luồng, nên phù hợp với các công cụ dữ liệu lớn.

**Phát biểu bài toán.** Mỗi tuần, hệ thống nhận các thay đổi mã nguồn mới và: (1) đo biến động của từng repo (Code Churn theo tệp, Entropy chuẩn hóa); (2) chấm điểm rủi ro cho các tệp bị sửa trong tuần, là xác suất tệp đó dính commit sửa lỗi trong 4 tuần tới (tham số), tính từ lịch sử các tuần trước.

* **Đầu vào:** lịch sử Git của các repo mã nguồn mở, phát lại theo thứ tự thời gian vào luồng (mô phỏng commit mới đến liên tục).  
* **Đầu ra:** (a) bảng xếp hạng tệp theo điểm rủi ro cho từng repo và tuần; (b) chuỗi Entropy theo thời gian của mỗi repo.  
* **Ý nghĩa thực tế:** chọn tệp cần review và kiểm thử trước; phát hiện tuần có thay đổi phân tán, dấu hiệu kiến trúc đang xấu đi.

## **II. Mô tả dữ liệu**

**Nguồn.** Lịch sử Git của 10 repo mã nguồn mở nổi tiếng trích bằng git log \--numstat. Danh sách repo đặt trong tệp cấu hình.

**Đơn vị dữ liệu.** Một bản ghi là một tệp bị sửa trong một commit, khóa (repo, commit\_hash, file\_path). Các trường: thời điểm, tác giả, số dòng thêm/xóa, số dòng tệp sau commit, nội dung commit message (văn bản tự do).

**Đặc trưng dữ liệu lớn.**

| Đặc trưng | Thể hiện |
| :---- | :---- |
| Volume | Hàng triệu bản ghi cấp tệp, lưu Parquet phân vùng |
| Velocity | Phát lại lịch sử qua Kafka, xử lý bằng Spark Structured Streaming |
| Variety | Số liệu số \+ văn bản phi cấu trúc (commit message), nhiều ngôn ngữ và loại tệp |
| Veracity | Tệp nhị phân, lockfile/vendor, merge commit, bot, bản ghi trùng khi nạp lại |
| Value | Xếp hạng tệp rủi ro và chuỗi Entropy |

**Nhãn kiểm chứng.** Mỗi mẫu ứng với một bộ ba (repo, tệp, tuần W) được gán nhãn nhị phân y \= 1 ("có lỗi") nếu tệp đó bị chạm bởi ít nhất một commit sửa lỗi (is\_bugfix \= 1\) trong 4 tuần kế tiếp (từ tuần W+1 đến W+4), ngược lại y \= 0\. Cờ is\_bugfix của từng commit được nhận diện tự động từ commit message bằng bộ phân loại văn bản ở mục III.2. Đặc trưng lấy từ giai đoạn trước, nhãn từ giai đoạn sau và chừa vùng đệm 4 tuần giữa hai tập khi chia theo thời gian để tránh rò rỉ dữ liệu. Nhãn có nhiễu nên kết quả được diễn giải là xếp hạng rủi ro, không phải dự đoán lỗi chắc chắn.

## **III. Kỹ thuật sử dụng**

### **1\. Kiến trúc dữ liệu lớn**

Git → producer → Kafka → Spark Structured Streaming → Parquet (phân vùng repo/tuần) → API.

* Kafka: một topic, khóa thông điệp theo repo, lược đồ JSON có phiên bản.  
* Spark Structured Streaming: cửa sổ theo tuần có watermark; tổng hợp theo (repo, tệp, tuần).  
* Parquet: lưu cột, nén, phân vùng theo (repo, tuần). Dữ liệu chỉ append nên không cần cơ sở dữ liệu giao dịch.

### **2\. Kỹ thuật xử lý**

* **Làm sạch trên luồng:** loại tệp nhị phân, lockfile/vendor, merge commit; loại bot bằng broadcast join với danh sách bot; khử trùng lặp theo khóa bằng cách ghi đè phân vùng khi nạp lại. Báo cáo thống kê trước/sau lọc và ảnh hưởng của lọc lên xếp hạng.  
* **Độ đo (Spark):**  
  * Churn tuyệt đối: $C\_abs\ =\ additions\ +\ deletions$. Churn tương đối: $C\_rel\ =\ (additions\ +\ deletions)\ /\ LOC\_after$ (Nagappan & Ball, 2005).  
  * Entropy chuẩn hóa của repo theo tuần (Hassan, 2009), với pᵢ là tỷ lệ churn của tệp i trong tổng churn của repo trong tuần và n là số tệp thay đổi; tuần chỉ có một tệp thì H \= 0:

$$H = -\frac{1}{\log_2(n)} \sum_{i=1}^{n} p_i \log_2(p_i)
$$

* **Xử lý văn bản phi cấu trúc:** Tokenizer \+ TF-IDF \+ bộ phân loại trong Spark ML để nhận diện commit sửa lỗi. Huấn luyện trên nhãn yếu (từ khóa), kiểm chứng trên khoảng 200 commit gán tay và so với cách chỉ dùng từ khóa.  
  1. Chuẩn hóa: chuyển chữ thường, bỏ ký tự đặc biệt, mã commit và số issue (ví dụ \#123).  
  2. Tokenizer tách commit message thành từng từ; StopWordsRemover bỏ các từ phổ biến không mang nghĩa (the, of, in...).  
  3. HashingTF đếm số lần mỗi từ xuất hiện trong commit (TF); mỗi commit thành một vector thưa.  
  4. IDF giảm trọng số các từ có mặt ở nhiều commit: $TF–IDF\ =\ TF\ ×\ log(N\ /\ df)$, với N là tổng số commit và df là số commit chứa từ đó. Từ hiếm như "crash", "null" được điểm cao hơn từ phổ biến như "update".  
  5. Hồi quy logistic (Spark ML) học trọng số của từng từ và cho xác suất commit là sửa lỗi.  
  6. Nhãn huấn luyện lấy từ từ khóa (fix, bug...); các từ khóa này bị loại khỏi đặc trưng để mô hình học thêm các từ ngữ cảnh khác thay vì chép lại luật từ khóa.  
  7. Kiểm chứng trên khoảng 200 commit gán tay: so precision, recall và F1 của mô hình với cách chỉ dùng từ khóa.  
* **Đặc trưng đầu vào cho mô hình rủi ro:** khi một tuần W đóng lại (watermark vượt qua), job trích xuất đặc trưng tính bộ 5 đặc trưng theo từng bộ ba (repo, tệp, tuần W) từ dữ liệu tổng hợp trong tuần và lịch sử các tuần trước trên Parquet:  
  * Churn tương đối: tỷ lệ $C\_rel\ =\ (dòng\ thêm\ +\ dòng\ xóa)\ /\ LOC\_after$ (số dòng tệp sau commit cuối cùng trong tuần).  
  * **Tần suất churn:** số lần tệp bị chỉnh sửa trong tuần W.  
  * Đóng góp vào Entropy: giá trị $Eᵢ\ =\ -pᵢ\ log₂(pᵢ)$, phản ánh tỷ trọng biến động của tệp i trong tổng churn của repository trong tuần.  
  * **Số tác giả:** số lập trình viên duy nhất (định danh theo email tác giả) đã chỉnh sửa tệp trong tuần.  
  * **Tần suất sửa lỗi gần đây:** số lần tệp bị chạm bởi các commit sửa lỗi (is\_bugfix \= 1\) trong cửa sổ lịch sử 4 tuần trước đó (tham số; bằng 0 nếu tệp chưa từng có commit sửa lỗi).  
* **Điểm rủi ro:** sử dụng mô hình hồi quy logistic (Spark MLlib) dự đoán xác suất tệp phát sinh lỗi trong 4 tuần kế tiếp (nhãn y ∈ {0, 1} lấy từ cờ is\_bugfix của các commit ở 4 tuần sau). Trước khi huấn luyện và suy luận, cả 5 đặc trưng được chuẩn hóa bằng hạng phần trăm (percent\_rank) trong nội bộ từng repository để tránh repository lớn lấn át repository nhỏ. Mô hình được huấn luyện một lần trên giai đoạn đầu (áp dụng trọng số lớp nghịch đảo tần suất để xử lý mất cân bằng nhãn), lưu bộ hệ số hồi quy, sau đó chấm điểm trực tiếp cho các tuần tiếp theo trong luồng.  
* **Tối ưu cho dữ liệu lớn:** xử lý data skew (repo lớn chiếm đa số bản ghi) bằng phân vùng theo (repo, tuần) hoặc salting; kiểm soát số tệp nhỏ bằng trigger và gộp tệp; partition pruning khi đọc lịch sử.  
  * **Lệch dữ liệu (data skew):** repo lớn như Linux có nhiều bản ghi hơn hẳn repo nhỏ, nên một số tác vụ Spark nặng hơn các tác vụ khác và cả job phải chờ tác vụ chậm nhất. Cách xử lý: phân vùng theo (repo, tuần) thay vì chỉ theo repo; nếu còn lệch thì dùng salting, tức thêm một số ngẫu nhiên vào khóa để chia nhỏ phần nặng rồi gộp kết quả lại.  
  * **Tệp nhỏ:** mỗi micro-batch ghi ra nhiều tệp Parquet nhỏ, đọc lại rất chậm. Cách xử lý: đặt trigger vài phút một lần và gộp các tệp nhỏ thành tệp lớn khi tuần đóng lại.  
  * **Partition pruning (cắt tỉa phân vùng):** Parquet được chia thư mục theo (repo, tuần). Khi cần lịch sử 4 tuần trước của một repo, Spark chỉ đọc đúng các thư mục đó và bỏ qua phần còn lại, nên không phải quét toàn bộ dữ liệu.  
  * **Broadcast join:** bảng nhỏ (danh sách bot) được sao chép tới mọi executor để nối cục bộ, tránh xáo trộn (shuffle) bảng bản ghi lớn qua mạng.

### **3\. Phương pháp đánh giá**

* **Độ đo đúng:** so với kết quả tính độc lập trên repo nhỏ.  
* **Giá trị xếp hạng:** precision@k (với k \= 10 và k \= 20\) và tương quan hạng, so sánh với baseline là Churn tuyệt đối trên tập kiểm thử chia theo thời gian.

### **4\. Kỹ thuật ngoài lề (hỗ trợ phát triển, không thuộc trọng tâm dữ liệu lớn)**

* **Docker Compose:** dựng Kafka (KRaft), Spark và các thành phần bằng một lệnh.  
* **Script trích xuất và producer (Python):** đọc git log \--numstat, đẩy JSON vào Kafka.  
* **FastAPI:** API đọc 2 endpoint (/ranking, /entropy) đọc kết quả trực tiếp từ Parquet.  
* **Tệp cấu hình** danh sách repo và danh sách bot; lược đồ thông điệp có phiên bản.  
* **Vẽ biểu đồ** cho báo cáo và tài liệu hướng dẫn chạy.

## **IV. Dự kiến sản phẩm**

* **Giải pháp:** pipeline Kafka → Spark → Parquet chạy được, kèm mã nguồn.  
* **Dữ liệu:** bộ dữ liệu cấp tệp đã làm sạch (Parquet) và bảng thống kê trước/sau lọc.  
* **Mô hình:** bộ phân loại commit message và mô hình điểm rủi ro đã huấn luyện.  
* **Báo cáo:** mô tả bài toán, dữ liệu, kỹ thuật; kết quả kiểm chứng độ đo, precision@k so với baseline, số liệu hiệu năng và mở rộng; hạn chế và hướng phát triển.  
* **Sản phẩm phụ:** API 2 endpoint để minh họa kết quả.

## **Tài liệu tham khảo**

* N. Nagappan, T. Ball, "Use of Relative Code Churn Measures to Predict System Defect Density", ICSE, 2005\.  
* A. E. Hassan, "Predicting Faults Using the Complexity of Code Changes", ICSE, 2009\.  
* Apache Spark, Structured Streaming Programming Guide và MLlib.  
* Apache Kafka Documentation.  
* Git Documentation, git-log.