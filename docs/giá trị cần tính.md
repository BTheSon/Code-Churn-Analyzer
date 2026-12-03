# Danh mục các giá trị cần tính toán trong Code Churn Analyzer

## Mục lục

1. [Code Churn tuyệt đối](#1-code-churn-tuyệt-đối)
2. [Code Churn tương đối](#2-code-churn-tương-đối)
3. [LOC sau thay đổi](#3-loc-sau-thay-đổi)
4. [Tần suất thay đổi của tệp](#4-tần-suất-thay-đổi-của-tệp)
5. [Số lượng tác giả chỉnh sửa tệp](#5-số-lượng-tác-giả-chỉnh-sửa-tệp)
6. [Tổng Code Churn của repository](#6-tổng-code-churn-của-repository)
7. [Số lượng tệp thay đổi](#7-số-lượng-tệp-thay-đổi)
8. [Entropy contribution](#8-entropy-contribution)
9. [Entropy chuẩn hóa](#9-entropy-chuẩn-hóa)
10. [Hoạt động commit theo ngày và tác giả](#10-hoạt-động-commit-theo-ngày-và-tác-giả)
11. [Phân loại commit sửa lỗi](#11-phân-loại-commit-sửa-lỗi)
12. [Tần suất sửa lỗi gần đây](#12-tần-suất-sửa-lỗi-gần-đây)
13. [Nhãn mục tiêu huấn luyện](#13-nhãn-mục-tiêu-huấn-luyện)
14. [Percent rank của đặc trưng](#14-percent-rank-của-đặc-trưng)
15. [Hệ số mô hình Logistic Regression](#15-hệ-số-mô-hình-logistic-regression)
16. [Điểm rủi ro của tệp](#16-điểm-rủi-ro-của-tệp)
17. [Precision@K](#17-precisionk)
18. [Tương quan thứ hạng](#18-tương-quan-thứ-hạng)

---

## 1. Code Churn tuyệt đối

### Công thức

Với một tệp trong một commit:

$$
Churn_{abs}=AddedLines+DeletedLines
$$

Với một tệp trong một tuần:

$$
Churn_{abs}(f,w)=
\sum_{c \in C(f,w)}
(AddedLines_c+DeletedLines_c)
$$

Trong đó:

- `AddedLines`: số dòng được thêm.
- `DeletedLines`: số dòng bị xóa.
- `C(f,w)`: tập commit có thay đổi tệp `f` trong tuần `w`.

### Mục đích

Đo tổng khối lượng thay đổi mã nguồn của một tệp, không phân biệt thay đổi đó là thêm hay xóa dòng.

Giá trị này giúp xác định tệp nào có lượng thay đổi lớn và repository nào đang trải qua giai đoạn biến động mạnh.

### Thành phần cần

- `added_lines`
- `deleted_lines`
- `repo`
- `commit_hash`
- `file_path`
- `committed_at`
- `week_start`

### Độ phức tạp

- Tính cho từng bản ghi: $O(1)$.
- Tổng hợp theo tệp và tuần: $O(N)$ nếu xử lý tuần tự N bản ghi.
- Với xử lý phân tán: cần thực hiện phép tổng hợp theo khóa `(repo, week_start, file_path)` và có thể phát sinh shuffle.

### Yêu cầu trước tính

- Dữ liệu thay đổi phải được làm sạch.
- Loại bỏ các thay đổi không thuộc phạm vi phân tích như tệp nhị phân, thay đổi chỉ về khoảng trắng, tệp sinh tự động và bot theo quy tắc của dự án.
- Bản ghi phải được khử trùng lặp.
- `added_lines` và `deleted_lines` phải có kiểu dữ liệu số.
- Phải xác định chính xác thời gian commit để đưa vào tuần tương ứng.

### Thành phần sử dụng

- **Dashboard:** hiển thị tổng số dòng thêm/xóa và mức biến động mã nguồn.
- **API:** cung cấp số liệu Churn theo repository, tệp và tuần.
- **Pipeline xử lý dữ liệu:** sử dụng làm giá trị cơ sở để tính Churn tương đối, tổng Churn repository và Entropy.
- **Baseline đánh giá mô hình:** dùng Churn tuyệt đối làm phương pháp xếp hạng đối chứng với Logistic Regression.

---

## 2. Code Churn tương đối

### Công thức

$$
Churn_{rel}=
\frac{AddedLines+DeletedLines}{LOC_{after}}
$$

Trong đó:

- `AddedLines`: số dòng thêm.
- `DeletedLines`: số dòng xóa.
- `LOC_after`: số dòng mã nguồn của tệp sau thay đổi.

### Mục đích

Đo mức độ thay đổi so với kích thước của tệp.

Churn tuyệt đối có thể khiến tệp lớn luôn có giá trị cao hơn tệp nhỏ. Churn tương đối giúp đánh giá mức độ thay đổi trong ngữ cảnh kích thước tệp.

Ví dụ:

- Tệp A có 100 LOC, thay đổi 20 dòng: Churn tương đối = 0.2.
- Tệp B có 1.000 LOC, thay đổi 20 dòng: Churn tương đối = 0.02.

Mặc dù hai tệp thay đổi cùng 20 dòng, mức biến động tương đối của tệp A cao hơn.

### Thành phần cần

- `added_lines`
- `deleted_lines`
- `loc_after`

### Độ phức tạp

- Tính cho từng tệp: $O(1)$.
- Tính cho N bản ghi: $O(N)$.
- Không cần thao tác sắp xếp dữ liệu.

### Yêu cầu trước tính

- Phải xác định được `LOC_after` chính xác.
- LOC phải tương ứng với trạng thái tệp sau commit hoặc sau thay đổi theo quy ước dữ liệu.
- Phải có quy tắc xử lý trường hợp `LOC_after = 0`.
- Phải thống nhất cách xử lý tệp bị xóa, tệp mới tạo và tệp rỗng.

### Thành phần sử dụng

- **Mô hình Logistic Regression:** một trong năm đặc trưng đầu vào.
- **Dashboard:** hỗ trợ so sánh mức độ biến động giữa các tệp có kích thước khác nhau.
- **API:** cung cấp giá trị Churn tương đối cho truy vấn phân tích.

---

## 3. LOC sau thay đổi

### Công thức

`LOC_after` là số dòng mã nguồn của tệp sau khi áp dụng thay đổi.

Tài liệu thiết kế hiện tại sử dụng trường `loc_after` nhưng chưa đặc tả đầy đủ thuật toán xác định LOC trong mọi trường hợp.

### Mục đích

Cung cấp kích thước tệp để tính Churn tương đối.

Đây là giá trị nền tảng để tránh đánh giá mức độ thay đổi chỉ dựa trên số dòng thêm và xóa.

### Thành phần cần

- Trạng thái nội dung tệp sau commit.
- `repo`
- `commit_hash`
- `file_path`
- Thứ tự commit trong lịch sử Git.

### Độ phức tạp

Nếu phải đọc nội dung tệp để đếm dòng:

- Độ phức tạp theo kích thước nội dung tệp: $O(L)$, với L là số dòng hoặc lượng dữ liệu cần đọc.
- Tính cho toàn bộ lịch sử phụ thuộc tổng kích thước các phiên bản tệp phải xử lý.

### Yêu cầu trước tính

- Phải xác định đúng phiên bản tệp sau commit.
- Phải xử lý đúng các trường hợp thêm, sửa, xóa và đổi tên tệp.
- Phải đảm bảo thứ tự lịch sử Git chính xác.
- Không được lấy thứ tự Kafka đến làm thứ tự lịch sử commit thay thế cho thứ tự thực tế trong Git.

### Thành phần sử dụng

- **Code Churn tương đối:** dùng làm mẫu số.
- **Mô hình Logistic Regression:** gián tiếp ảnh hưởng đến đặc trưng `churn_rel`.

---

## 4. Tần suất thay đổi của tệp

### Công thức

$$
ChurnCount(f,w)=
COUNT(C(f,w))
$$

Trong đó `C(f,w)` là tập commit có chỉnh sửa tệp `f` trong tuần `w`.

### Mục đích

Đo số lần một tệp được chỉnh sửa trong một tuần.

Giá trị này khác với Churn tuyệt đối:

- Churn tuyệt đối đo khối lượng dòng mã thay đổi.
- Churn count đo số lần tệp xuất hiện trong các commit thay đổi.

Một tệp có thể có Churn tuyệt đối thấp nhưng được chỉnh sửa liên tục.

### Thành phần cần

- `repo`
- `commit_hash`
- `file_path`
- `committed_at`
- `week_start`

### Độ phức tạp

- Tổng hợp tuần tự: $O(N)$.
- Xử lý phân tán: tổng hợp theo `(repo, week_start, file_path)`, có thể phát sinh shuffle.

### Yêu cầu trước tính

- Phải xác định một bản ghi tương ứng với một tệp trong một commit.
- Phải khử trùng lặp theo khóa logic `(repo, commit_hash, file_path)`.
- Phải thống nhất cách xử lý merge commit và commit có nhiều thay đổi trên cùng tệp.

### Thành phần sử dụng

- **Mô hình Logistic Regression:** một trong năm đặc trưng đầu vào.
- **Dashboard:** có thể dùng để thống kê tần suất tệp bị chỉnh sửa.
- **API:** cung cấp dữ liệu thống kê theo tệp và tuần.

---

## 5. Số lượng tác giả chỉnh sửa tệp

### Công thức

$$
NAuthors(f,w)=
COUNT(DISTINCT\ author\_email)
$$

Tính trên các commit chỉnh sửa tệp `f` trong tuần `w`.

### Mục đích

Đo số lượng lập trình viên khác nhau cùng tham gia chỉnh sửa một tệp trong một tuần.

Giá trị này cung cấp thông tin về mức độ phân tán người tham gia thay đổi mã nguồn.

### Thành phần cần

- `repo`
- `file_path`
- `commit_hash`
- `author_email`
- `committed_at`
- `week_start`

### Độ phức tạp

- Xét N bản ghi: $O(N)$ với cấu trúc dữ liệu tập hợp phù hợp.
- Cần duy trì tập giá trị email khác nhau cho từng nhóm.
- Trong xử lý phân tán, phép `COUNT DISTINCT` có thể phát sinh shuffle và yêu cầu bộ nhớ lớn khi số lượng tác giả cao.

### Yêu cầu trước tính

- Phải xác định danh tính tác giả bằng `author_email`.
- Không dùng `author_name` làm khóa định danh vì tên có thể trùng hoặc thay đổi.
- Cần có quy tắc xử lý email thiếu hoặc không hợp lệ.

### Thành phần sử dụng

- **Mô hình Logistic Regression:** một trong năm đặc trưng đầu vào.
- **Dashboard:** phân tích hoạt động cộng tác và mức độ tham gia của các tác giả.
- **API:** cung cấp số liệu thống kê theo tệp và tuần.

---

## 6. Tổng Code Churn của repository

### Công thức

$$
TotalChurn(r,w)=
\sum_{f \in F(r,w)}Churn_{abs}(f,w)
$$

Trong đó:

- `r`: repository.
- `w`: tuần.
- `F(r,w)`: tập tệp có thay đổi trong repository và tuần đó.

### Mục đích

Xác định tổng khối lượng thay đổi mã nguồn của toàn repository trong một tuần.

Đây là giá trị trung gian để xác định tỷ trọng Churn của từng tệp khi tính Entropy.

### Thành phần cần

- `repo`
- `week_start`
- `file_path`
- `churn_abs`

### Độ phức tạp

- Tổng hợp N bản ghi: $O(N)$.
- Xử lý phân tán: phép `SUM` theo `(repo, week_start)`.

### Yêu cầu trước tính

- Churn tuyệt đối của từng tệp phải được tính chính xác.
- Dữ liệu phải được khử trùng lặp.
- Các tệp phải được nhóm đúng repository và tuần.
- Phải xác định cách xử lý tuần không có thay đổi.

### Thành phần sử dụng

- **Entropy contribution:** dùng làm mẫu số để tính tỷ trọng Churn của từng tệp.
- **Entropy chuẩn hóa:** là cơ sở tính phân phối Churn.
- **Dashboard:** có thể dùng để thống kê tổng biến động repository theo tuần.

---

## 7. Số lượng tệp thay đổi

### Công thức

$$
NFiles(r,w)=
COUNT(DISTINCT\ file\_path)
$$

Tính trên các tệp có thay đổi trong repository `r` ở tuần `w`.

### Mục đích

Xác định số lượng tệp tham gia vào quá trình thay đổi mã nguồn trong một tuần.

Giá trị này là đầu vào để chuẩn hóa Entropy theo số lượng tệp.

### Thành phần cần

- `repo`
- `week_start`
- `file_path`

### Độ phức tạp

- Xét N bản ghi: $O(N)$ với cấu trúc dữ liệu tập hợp phù hợp.
- Phải duy trì tập hợp các đường dẫn tệp khác nhau theo repository và tuần.
- Trong xử lý phân tán, `COUNT DISTINCT` có thể phát sinh shuffle.

### Yêu cầu trước tính

- Đường dẫn tệp phải được chuẩn hóa.
- Cùng một tệp không được đếm nhiều lần trong cùng repository và tuần.
- Phải thống nhất cách xử lý đổi tên tệp.

### Thành phần sử dụng

- **Entropy chuẩn hóa:** dùng để tính mẫu số $\log_2(n)$.
- **Dashboard:** có thể dùng để hiển thị phạm vi tệp thay đổi trong tuần.

---

## 8. Entropy contribution

### Công thức

Tỷ trọng Churn của tệp:

$$
p_i=\frac{Churn_{abs,i}}{TotalChurn}
$$

Entropy contribution của tệp:

$$
EntropyContribution_i=-p_i\log_2(p_i)
$$

### Mục đích

Đo mức đóng góp của một tệp vào Entropy toàn repository.

Giá trị này thể hiện mức độ ảnh hưởng của tệp trong phân phối biến động mã nguồn.

Đây không phải Entropy của riêng tệp và cũng không phải tỷ lệ phần trăm.

### Thành phần cần

- `churn_abs` của từng tệp.
- `total_churn` của repository trong tuần.
- `repo`
- `week_start`
- `file_path`

### Độ phức tạp

- Tính cho từng tệp: $O(1)$.
- Tính cho N tệp: $O(N)$.
- Cần tính `total_churn` trước khi tính giá trị này.

### Yêu cầu trước tính

- Phải có tổng Churn của repository.
- Phải đảm bảo `total_churn > 0`.
- Khi $p_i=0$, cần áp dụng quy ước giới hạn $0\log_2(0)=0$.
- Phải xác định cách xử lý repository không có thay đổi trong tuần.

### Thành phần sử dụng

- **Mô hình Logistic Regression:** một trong năm đặc trưng đầu vào.
- **Pipeline tính Entropy:** dùng để tổng hợp Entropy toàn repository.

---

## 9. Entropy chuẩn hóa

### Công thức

Entropy toàn repository:

$$
H(r,w)=
-\sum_{i=1}^{n}p_i\log_2(p_i)
$$

Entropy chuẩn hóa:

$$
EntropyNorm(r,w)=
\frac{H(r,w)}{\log_2(n)}
$$

Trong đó:

- $n$: số lượng tệp thay đổi trong repository và tuần.
- $p_i$: tỷ trọng Churn của tệp thứ i trong tổng Churn repository.

### Mục đích

Đo mức độ phân tán của thay đổi mã nguồn giữa các tệp trong repository.

- Entropy thấp: thay đổi tập trung vào một số ít tệp.
- Entropy cao: thay đổi phân tán trên nhiều tệp.

Chuẩn hóa giúp đưa Entropy về thang đo 0–1 trong trường hợp $n>1$ và tổng Churn dương.

### Thành phần cần

- `churn_abs` của từng tệp.
- `total_churn`.
- `n_files`.
- `repo`
- `week_start`

### Độ phức tạp

- Tính tỷ trọng cho N tệp: $O(N)$.
- Tính tổng Entropy: $O(N)$.
- Tổng độ phức tạp: $O(N)$ cho mỗi repository và tuần, không tính chi phí shuffle khi phân tán.

### Yêu cầu trước tính

- Phải tính được `total_churn`.
- Phải tính được `n_files`.
- Phải xác định cách xử lý $n=1$, vì $\log_2(1)=0$.
- Phải xác định cách xử lý trường hợp tổng Churn bằng 0.

Quy ước trong thiết kế hiện tại: khi chỉ có một tệp thay đổi, Entropy chuẩn hóa bằng 0.

### Thành phần sử dụng

- **Dashboard:** hiển thị chuỗi Entropy theo tuần.
- **API:** cung cấp Entropy của repository theo tuần.
- **Quản lý dự án:** theo dõi giai đoạn thay đổi phân tán bất thường.

---

## 10. Hoạt động commit theo ngày và tác giả

### Công thức

Số commit:

$$
Commits(r,d,a)=COUNT(DISTINCT\ commit\_hash)
$$

Tổng dòng thêm:

$$
Added(r,d,a)=\sum added\_lines
$$

Tổng dòng xóa:

$$
Deleted(r,d,a)=\sum deleted\_lines
$$

Trong đó:

- `r`: repository.
- `d`: ngày.
- `a`: tác giả.

### Mục đích

Thống kê hoạt động phát triển phần mềm theo thời gian và theo tác giả.

Giúp người dùng quan sát cường độ commit, lượng mã được thêm và lượng mã bị xóa.

### Thành phần cần

- `repo`
- `commit_hash`
- `author_email`
- `committed_at`
- `added_lines`
- `deleted_lines`

### Độ phức tạp

- Tổng hợp N bản ghi: $O(N)$.
- Cần nhóm dữ liệu theo `(repo, day, author_email)`.
- Khi xử lý phân tán, có thể phát sinh shuffle theo khóa nhóm.

### Yêu cầu trước tính

- Phải xác định ngày từ `committed_at`.
- Phải thống nhất timezone; thiết kế hiện tại sử dụng UTC cho thời gian lưu trữ.
- Phải khử trùng lặp bản ghi.
- Cần xác định cách đếm commit khi một commit thay đổi nhiều tệp.

### Thành phần sử dụng

- **Dashboard:** biểu đồ hoạt động commit theo ngày và tác giả.
- **API:** cung cấp dữ liệu hoạt động theo repository, ngày và tác giả.
- **Quản lý dự án:** theo dõi hoạt động phát triển và mức độ đóng góp.

---

## 11. Phân loại commit sửa lỗi

### Công thức / phương pháp

Đây là bài toán phân loại văn bản, không sử dụng một công thức số học đơn giản.

Quy trình:

1. Chuẩn hóa commit message.
2. Tokenizer.
3. StopWordsRemover.
4. HashingTF.
5. IDF.
6. Logistic Regression.
7. Sinh nhãn dự đoán `is_bugfix`.

Công thức IDF:

$$
IDF(t)=\log\left(\frac{N}{DF(t)}\right)
$$

Trong đó:

- $N$: tổng số commit message.
- $DF(t)$: số commit message có chứa từ $t$.

TF-IDF:

$$
TFIDF(t,d)=TF(t,d)\times IDF(t)
$$

### Mục đích

Xác định commit có khả năng là commit sửa lỗi hay không.

Kết quả được dùng để xây dựng lịch sử sửa lỗi của từng tệp và tạo dữ liệu huấn luyện mô hình rủi ro.

### Thành phần cần

- `commit_hash`
- `commit_message`
- Nhãn huấn luyện `is_bugfix` hoặc nhãn yếu từ từ khóa.
- Bộ dữ liệu commit message đã được làm sạch.
- Dữ liệu gán nhãn thủ công để kiểm chứng.

### Độ phức tạp

Phụ thuộc vào:

- Số lượng commit message.
- Tổng số token.
- Kích thước không gian đặc trưng HashingTF.
- Số vòng lặp huấn luyện Logistic Regression.

Quá trình tiền xử lý và tạo đặc trưng văn bản cần duyệt qua nội dung commit message. Huấn luyện mô hình có chi phí phụ thuộc số mẫu, số đặc trưng và số vòng lặp tối ưu.

### Yêu cầu trước tính

- Commit message phải được chuẩn hóa.
- Phải có nhãn huấn luyện.
- Tài liệu mô tả sử dụng từ khóa như `fix`, `bug` để tạo nhãn yếu.
- Cần tập dữ liệu khoảng 200 commit được gán nhãn thủ công để kiểm chứng.
- Cần loại bỏ các từ khóa tạo nhãn yếu khỏi đặc trưng để tránh mô hình chỉ học lại quy tắc gán nhãn.

### Thành phần sử dụng

- **Tần suất sửa lỗi gần đây:** sử dụng `is_bugfix` để đếm lịch sử sửa lỗi.
- **Nhãn mục tiêu:** xác định commit sửa lỗi trong giai đoạn tương lai.
- **Mô hình rủi ro:** gián tiếp sử dụng kết quả phân loại commit.

---

## 12. Tần suất sửa lỗi gần đây

### Công thức

Với tệp `f` tại tuần W:

$$
RecentBugfixFrequency(f,W)=
COUNT(BugfixTouches(f,[W-4,W-1]))
$$

Trong đó `BugfixTouches` là các lần tệp được chạm bởi commit có `is_bugfix = 1` trong 4 tuần trước tuần W.

### Mục đích

Đo lịch sử sửa lỗi gần đây của tệp.

Một tệp thường xuyên xuất hiện trong các commit sửa lỗi có thể tiếp tục là khu vực cần ưu tiên kiểm tra.

### Thành phần cần

- `repo`
- `file_path`
- `commit_hash`
- `week_start`
- `is_bugfix`

### Độ phức tạp

Nếu dữ liệu đã được sắp xếp hoặc phân vùng theo repository, tệp và tuần:

- Có thể tính bằng phép tổng hợp trên cửa sổ 4 tuần.
- Chi phí phụ thuộc số bản ghi trong cửa sổ và cách tổ chức dữ liệu.
- Nếu phải quét lại toàn bộ lịch sử cho mỗi tuần thì chi phí sẽ cao hơn đáng kể.

### Yêu cầu trước tính

- Phải có kết quả phân loại `is_bugfix`.
- Phải xác định tuần W và phạm vi 4 tuần trước W.
- Không được sử dụng commit ở tuần W hoặc tương lai để tính đặc trưng lịch sử.
- Phải thống nhất cách đếm: số commit sửa lỗi khác nhau hay số lần tệp xuất hiện trong các commit sửa lỗi.

Tài liệu hiện tại mô tả số lần tệp bị chạm bởi commit sửa lỗi. Tuy nhiên, cần chốt rõ cách xử lý khi một commit có nhiều bản ghi liên quan đến cùng tệp.

### Thành phần sử dụng

- **Mô hình Logistic Regression:** một trong năm đặc trưng đầu vào.

---

## 13. Nhãn mục tiêu huấn luyện

### Công thức

Với tệp `f` tại tuần W:

$$
y(f,W)=
\begin{cases}
1 & \text{nếu tệp bị chạm bởi ít nhất một commit sửa lỗi trong } [W+1,W+4]\\
0 & \text{ngược lại}
\end{cases}
$$

### Mục đích

Tạo đáp án cho mô hình học máy.

Mô hình sử dụng các đặc trưng ở tuần W để học cách dự đoán khả năng tệp xuất hiện trong các commit sửa lỗi ở 4 tuần tiếp theo.

Đây là nhãn đại diện dựa trên commit sửa lỗi, không phải bằng chứng tuyệt đối rằng tệp thực sự có lỗi.

### Thành phần cần

- `repo`
- `file_path`
- `week_start`
- `is_bugfix`
- Lịch sử commit trong 4 tuần sau W.

### Độ phức tạp

- Nếu dữ liệu đã được nhóm theo tệp và tuần: có thể tính bằng phép tổng hợp trên các cửa sổ thời gian.
- Nếu phải đối chiếu từng tệp với lịch sử commit tương lai: chi phí phụ thuộc số bản ghi và cách tổ chức join.
- Cần tránh join không cần thiết trên toàn bộ lịch sử.

### Yêu cầu trước tính

- Phải có kết quả `is_bugfix`.
- Phải có đủ lịch sử 4 tuần sau W.
- Phải phân tách rõ dữ liệu đặc trưng và dữ liệu nhãn.
- Không được để thông tin tương lai lọt vào đặc trưng.
- Cần chia tập huấn luyện và kiểm thử theo thời gian.

### Thành phần sử dụng

- **Logistic Regression:** nhãn mục tiêu để huấn luyện.
- **Đánh giá mô hình:** dùng làm đáp án tham chiếu để tính Precision@K và tương quan hạng.

---

## 14. Percent rank của đặc trưng

### Công thức

Percent rank chuyển giá trị của một đặc trưng thành thứ hạng phần trăm trong nội bộ repository.

Một dạng công thức tổng quát:

$$
PercentRank(x)=
\frac{Rank(x)-1}{N-1}
$$

Trong đó:

- `Rank(x)`: thứ hạng của giá trị x trong tập so sánh.
- `N`: số mẫu trong tập so sánh.

Công thức trên là cách biểu diễn tham khảo; cần chốt chính xác quy tắc xử lý giá trị trùng hạng và tập dữ liệu nhỏ theo cách triển khai được chọn.

### Mục đích

Chuẩn hóa đặc trưng giữa các repository có quy mô khác nhau.

Repository lớn có thể có số dòng thay đổi, số commit và số tác giả cao hơn repository nhỏ. Percent rank giúp mô hình đánh giá vị trí tương đối của một tệp trong repository thay vì chỉ dựa vào giá trị tuyệt đối.

### Thành phần cần

- Năm đặc trưng:
  - `churn_rel`
  - `churn_count`
  - `entropy_contrib`
  - `n_authors`
  - `recent_bugfix_frequency`
- `repo`
- Tập mẫu dùng để xác định phân phối và thứ hạng.

### Độ phức tạp

- Nếu phải sắp xếp N giá trị: $O(N\log N)$.
- Nếu dữ liệu đã được sắp xếp: có thể xác định thứ hạng trong $O(N)$.
- Cần thực hiện riêng theo từng repository và từng đặc trưng.

### Yêu cầu trước tính

- Phải có đủ năm đặc trưng.
- Phải xác định tập dữ liệu dùng để xếp hạng.
- Phải thống nhất cách xử lý giá trị trùng nhau.
- Phải thống nhất cách xử lý repository có ít mẫu.
- Cần bảo đảm quy tắc chuẩn hóa nhất quán giữa huấn luyện và suy luận, tránh sử dụng dữ liệu tương lai để chuẩn hóa dữ liệu quá khứ.

### Thành phần sử dụng

- **Logistic Regression:** sử dụng năm đặc trưng sau chuẩn hóa làm đầu vào huấn luyện và suy luận.

---

## 15. Hệ số mô hình Logistic Regression

### Công thức

Hàm dự đoán Logistic Regression:

$$
P(y=1|X)=
\frac{1}{1+e^{-z}}
$$

Trong đó:

$$
z=\beta_0+\sum_{i=1}^{n}\beta_i x_i
$$

- $\beta_0$: hệ số chặn.
- $\beta_i$: hệ số mô hình học được.
- $x_i$: đặc trưng đầu vào.

### Mục đích

Học mối quan hệ giữa năm đặc trưng và khả năng tệp xuất hiện trong các commit sửa lỗi ở tương lai.

Các hệ số được lưu lại để sử dụng khi chấm điểm dữ liệu mới mà không cần huấn luyện lại ở mỗi lần suy luận.

### Thành phần cần

- Năm đặc trưng đã chuẩn hóa.
- Nhãn mục tiêu `y`.
- Tập dữ liệu huấn luyện.
- Cấu hình Logistic Regression.
- Trọng số lớp để xử lý mất cân bằng nhãn.

### Độ phức tạp

Chi phí huấn luyện phụ thuộc:

- Số mẫu huấn luyện N.
- Số đặc trưng D.
- Số vòng lặp tối ưu T.

Với dữ liệu đặc trưng dày, chi phí mỗi vòng lặp thường tỷ lệ với $O(ND)$. Tổng chi phí phụ thuộc số vòng lặp và thuật toán tối ưu.

### Yêu cầu trước tính

- Phải có đầy đủ đặc trưng và nhãn.
- Phải xử lý dữ liệu thiếu.
- Phải chuẩn hóa đặc trưng.
- Phải xử lý mất cân bằng nhãn theo thiết kế.
- Phải chia dữ liệu theo thời gian để tránh rò rỉ thông tin.

### Thành phần sử dụng

- **Mô hình dự đoán rủi ro:** sử dụng hệ số đã học để tính điểm rủi ro.
- **Lưu trữ mô hình:** lưu các hệ số và phiên bản mô hình để phục vụ suy luận.

---

## 16. Điểm rủi ro của tệp

### Công thức

$$
RiskScore(f,W)=
P(y=1|X_{f,W})
$$

Với Logistic Regression:

$$
RiskScore=
\frac{1}{1+e^{-(\beta_0+\sum_i\beta_i x_i)}}
$$

### Mục đích

Ước lượng khả năng tệp xuất hiện trong các commit sửa lỗi trong 4 tuần tiếp theo.

Giá trị này dùng để xếp hạng tệp, giúp người dùng ưu tiên review và kiểm thử.

Điểm rủi ro là đầu ra của mô hình dự đoán. Không nên mặc định rằng đây là xác suất đã được hiệu chỉnh tốt nếu chưa thực hiện kiểm định calibration.

### Thành phần cần

- Năm đặc trưng đã chuẩn hóa.
- Hệ số Logistic Regression.
- Phiên bản mô hình.
- `repo`
- `file_path`
- `week_start`

### Độ phức tạp

- Tính cho một tệp với D đặc trưng: $O(D)$.
- Với năm đặc trưng: chi phí suy luận cho mỗi tệp gần như hằng số.
- Sắp xếp N tệp theo Risk score: $O(N\log N)$.

### Yêu cầu trước tính

- Phải có mô hình đã huấn luyện.
- Phải có đủ năm đặc trưng.
- Phải sử dụng cùng quy tắc chuẩn hóa như lúc huấn luyện.
- Phải xác định phiên bản mô hình đang được sử dụng.

### Thành phần sử dụng

- **API:** truy vấn và trả về bảng xếp hạng rủi ro.
- **Dashboard:** hiển thị bảng xếp hạng tệp theo Risk score giảm dần.
- **Nhà phát triển:** ưu tiên review và kiểm thử tệp có điểm rủi ro cao.

---

## 17. Precision@K

### Công thức

$$
Precision@K=
\frac{\text{Số tệp dương tính trong K tệp đứng đầu}}
{K}
$$

Trong đó:

- K là số lượng tệp được chọn từ đầu bảng xếp hạng.
- Tệp dương tính là tệp có nhãn mục tiêu `y = 1`.

Dự án sử dụng:

- Precision@10.
- Precision@20.

### Mục đích

Đánh giá chất lượng nhóm tệp được mô hình xếp hạng rủi ro cao nhất.

Đây là chỉ số phù hợp với mục tiêu thực tế: nhóm phát triển chỉ có thể ưu tiên kiểm tra một số lượng tệp giới hạn.

### Thành phần cần

- Danh sách tệp được sắp xếp theo `risk_score`.
- Nhãn mục tiêu `y`.
- Giá trị K.

### Độ phức tạp

- Sắp xếp N tệp: $O(N\log N)$.
- Tính Precision@K sau khi có danh sách xếp hạng: $O(K)$.

### Yêu cầu trước tính

- Phải có dự đoán của mô hình.
- Phải có nhãn tham chiếu cho tập kiểm thử.
- Phải sử dụng tập kiểm thử tách theo thời gian.
- Phải thống nhất cách xử lý khi số tệp ít hơn K.

### Thành phần sử dụng

- **Đánh giá mô hình:** kiểm tra chất lượng xếp hạng.
- **Báo cáo thực nghiệm:** so sánh mô hình Logistic Regression với baseline Churn tuyệt đối.

---

## 18. Tương quan thứ hạng

### Công thức

Tài liệu thiết kế yêu cầu đánh giá tương quan hạng nhưng chưa xác định cụ thể hệ số tương quan sẽ sử dụng.

Hai phương pháp có thể xem xét là:

**Spearman:**

$$
\rho=
1-\frac{6\sum d_i^2}{n(n^2-1)}
$$

Công thức trên áp dụng trực tiếp khi không có hạng đồng hạng.

**Kendall Tau:**

Đo mức độ đồng thuận giữa các cặp thứ hạng dựa trên số cặp concordant và discordant.

### Mục đích

Đánh giá mức độ tương đồng giữa thứ tự xếp hạng của mô hình và thứ tự tham chiếu.

Precision@K chỉ tập trung vào nhóm đầu bảng; tương quan hạng giúp đánh giá mức độ nhất quán của thứ tự trên toàn bộ tập tệp.

### Thành phần cần

- Danh sách tệp được xếp hạng bởi mô hình.
- Danh sách thứ hạng tham chiếu.
- Tập kiểm thử.
- Nhãn mục tiêu hoặc quy tắc tạo thứ hạng tham chiếu đã được thống nhất.

### Độ phức tạp

- Tính thứ hạng thường cần sắp xếp: $O(N\log N)$.
- Spearman sau khi có thứ hạng: $O(N)$.
- Kendall Tau có thể tính $O(N\log N)$ bằng cấu trúc dữ liệu phù hợp; cách tính trực tiếp theo từng cặp có thể là $O(N^2)$.

### Yêu cầu trước tính

- Phải xác định phương pháp tương quan cụ thể.
- Phải xác định thứ hạng tham chiếu.
- Phải thống nhất cách xử lý đồng hạng.
- Phải sử dụng cùng tập kiểm thử khi so sánh các phương pháp.

### Thành phần sử dụng

- **Đánh giá mô hình:** so sánh thứ tự xếp hạng của Logistic Regression với baseline Churn tuyệt đối.
- **Báo cáo thực nghiệm:** đánh giá khả năng sắp xếp thứ tự ưu tiên của mô hình.

---

# Các vấn đề cần xác định trước khi triển khai

| STT | Vấn đề | Nội dung cần xác định |
|---:|---|---|
| 1 | `LOC_after = 0` | Quy tắc xử lý khi tính Churn tương đối. |
| 2 | Không có Churn | Quy tắc tính Entropy và Entropy contribution khi tổng Churn bằng 0. |
| 3 | Chỉ có một tệp thay đổi | Quy tắc Entropy chuẩn hóa khi $n=1$. |
| 4 | `recent_bugfix_frequency` | Đếm số commit sửa lỗi khác nhau hay số lần tệp bị chạm. |
| 5 | Percent rank | Quy tắc xử lý đồng hạng, tập dữ liệu nhỏ và phân phối dùng khi suy luận. |
| 6 | Nhãn `y` | Xác nhận cách xác định commit sửa lỗi và cách xử lý dữ liệu chưa đủ 4 tuần tương lai. |
| 7 | Tương quan hạng | Chọn Spearman hay Kendall Tau và xác định thứ hạng tham chiếu. |
| 8 | `LOC_after` | Đặc tả chính xác cách tính từ trạng thái Git, đặc biệt với xóa và đổi tên tệp. |

# Thứ tự phụ thuộc giữa các giá trị

```text
Dữ liệu Git cấp tệp
    |
    +--> LOC_after
    |
    +--> added_lines + deleted_lines
              |
              +--> Churn tuyệt đối
              |       |
              |       +--> Tổng Churn repository
              |       |       |
              |       |       +--> Tỷ trọng Churn từng tệp
              |       |               |
              |       |               +--> Entropy contribution
              |       |               |
              |       |               +--> Entropy chuẩn hóa
              |       |
              |       +--> Baseline xếp hạng
              |
              +--> Churn tương đối
              |
              +--> Hoạt động commit
              
Dữ liệu commit message
    |
    +--> Phân loại is_bugfix
              |
              +--> Tần suất sửa lỗi gần đây
              |
              +--> Nhãn mục tiêu y

Năm đặc trưng
    |
    +--> Percent rank
              |
              +--> Logistic Regression
                        |
                        +--> Hệ số mô hình
                        |
                        +--> Risk score
                                  |
                                  +--> Xếp hạng tệp
                                          |
                                          +--> Precision@K
                                          |
                                          +--> Tương quan thứ hạng
```

# Ghi chú về độ phức tạp

Các độ phức tạp trong tài liệu này là ước lượng thuật toán ở mức khái quát, không phải cam kết hiệu năng của hệ thống.

- $O(1)$: thời gian thực hiện không phụ thuộc số lượng bản ghi.
- $O(N)$: thời gian tăng tuyến tính theo số bản ghi.
- $O(N\log N)$: thường xuất hiện khi cần sắp xếp.
- $O(N^2)$: thường xuất hiện khi so sánh trực tiếp từng cặp phần tử.

Trong hệ thống xử lý dữ liệu lớn, độ phức tạp thuật toán chưa phản ánh toàn bộ chi phí. Cần tính thêm chi phí shuffle, phân vùng, bộ nhớ, đọc/ghi dữ liệu và xử lý dữ liệu lệch (data skew).