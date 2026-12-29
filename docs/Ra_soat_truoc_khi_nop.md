# Rà soát trước khi nộp báo cáo Code Churn Analyzer

Đối chiếu bản `8b8a7ec` với [báo cáo](Phan_tich_thiet_ke_he_thong.md). [Trạng thái task](agent-tasks/data-pipeline/STATUS.md) ghi hoàn thành 11 task pipeline. Tiêu chí nghiệm thu toàn hệ thống được xét riêng theo Bảng 4.2.

**Khuyến nghị chưa nộp nguyên bản.** Ưu tiên sửa cách đánh giá và phạm vi kết luận. Chưa có quy định chấm điểm của khoa để kết luận về điều kiện hành chính.

## Đối chiếu Bảng 4.2 với Bảng 4.3

| Ca | Kết luận rà soát | Việc cần làm |
|---|---|---|
| TC-01 | Giữ đạt một phần | Nêu rõ lọc 0/0 chưa loại được diff chỉ đổi khoảng trắng. Giữ giới hạn đổi tên theo DEC-29. |
| TC-02 | Kết quả mô tả phù hợp | Kèm số khóa, tổng added/deleted trước và sau replay cùng truy vấn kiểm tra. |
| TC-03, TC-04 | Kết quả mô tả phù hợp | Kèm script đối chiếu độc lập và sai số lớn nhất. |
| TC-05 | Đạt một phần | Dòng 1096 yêu cầu chỉ gửi 3 commit. Dòng 1121 chứng minh trích xuất delta và kết quả theo tuần. [Producer](../ingestion/kafka_producer/cli.py#L101) vẫn phát lại feed. Đếm riêng commit trên Kafka trước dedup và số khóa mới sau sink. |
| TC-06 | Đạt trên tập nhỏ hơn kế hoạch | Dòng 1097 yêu cầu 10 repo. Dòng 1122 đo riêng 1 và 5 repo. Giữ các giá trị đã đo, ghi rõ phạm vi và nhãn proxy. Cần chạy đủ 10 để kết luận theo kế hoạch gốc. |
| TC-07, TC-08 | Phù hợp ở mức unit test và đặc tả API | Phân biệt 7 unit test với 1 integration test. Đính kèm kết quả ClickHouse thật nếu ghi 8/8. |
| TC-09 | Giữ đạt một phần | Đổi repo và khoảng tuần trên trình duyệt nối API thật, kiểm tra cả bảng và biểu đồ. Unit test chưa thay thế được bước này. |
| TC-10 | Đạt ngưỡng trên 9 repo | Dòng 1101 yêu cầu 10 repo. [Danh sách repo](../api/app/queries.py#L86) hợp nhất YAML và ClickHouse nên 10 mục trả về chưa chứng minh 10 repo có dữ liệu. Ghi rõ số repo có dữ liệu theo từng bảng. |
| TC-11 | Phù hợp phép đo trung vị | Giữ mô tả availableNow và điểm kết thúc tại file_changes. Không suy rộng sang thời điểm dashboard có điểm rủi ro mới. |
| TC-12 | Giữ đạt một phần | 12,6 giây chưa đủ 2 giờ. Ghi rõ RSS đo trên tiến trình nào. |
| TC-13 | Cần làm rõ đơn vị đếm | Dòng 1104 nên so số sự kiện file_change với số dòng cấp tệp. Dòng 1129 còn có 298 sự kiện commit riêng, tổng hai loại là 597. |
| TC-14 | Chưa đạt đủ kỳ vọng | [load_config](../ingestion/scripts/clone_repos.py#L186) báo lỗi và dừng toàn bộ. Dòng 1105 còn yêu cầu tiếp tục với repo hợp lệ. Nếu giữ fail-fast, ghi nhận thay đổi tiêu chí và lý do. |

Không giữ số 11/14 ở phần tóm tắt dòng 178 và dòng 1132 khi chưa thống nhất lại các ca trên. Không tự đổi điều kiện ban đầu để hợp thức hóa kết quả.

## Các kết luận cần giới hạn

- **NFR-03** yêu cầu một lần chạy đầy đủ (dòng 632). Bảng 4.4 dùng 5 repo giai đoạn 2025–2026 và 9 repo năm 2026. Cần chỉ rõ tác vụ, đầu vào, đầu ra, mốc bắt đầu và kết thúc. Chưa đủ căn cứ kết luận chạy đầy đủ dưới 30 phút ở dòng 1157.
- **NFR-10** có số đo tăng tải và số lõi. Mô tả xu hướng quan sát được trên 1, 5, 9 repo thay cho kế hoạch 1, 5, 10. Chỉ coi giới hạn SSD và shuffle là giả thuyết khi chưa có số đo I/O và Spark UI.
- **Số bản ghi** trong [health](../api/app/queries.py#L67) là tổng 5 bảng có đơn vị khác nhau. Ghi rõ 3.439.942 là tổng số dòng lưu trữ, tránh diễn giải thành số commit hoặc số thay đổi tệp duy nhất.
- **ML** có metadata cục bộ tại `data/models/risk_logistic/risk_logistic-20261218-001/metadata.json`. Tập test 950 dòng khớp precision@10, precision@20 và Spearman của cả mô hình lẫn baseline ở Bảng 4.4. Chưa tìm thấy bằng chứng tương đương cho 96.460 mẫu đa repo trong thư mục mô hình đã kiểm tra. Nên kèm metadata đã lược bỏ thông tin riêng tư trong phụ lục vì data/ bị gitignore. Chưa có đánh giá độc lập khoảng 200 commit gán nhãn tay. Chưa thể quy mức cải thiện riêng cho percent_rank khi chưa thử bỏ đặc trưng này.

## Rủi ro cần kiểm thử hồi quy

**UNRESOLVED — tuần trở thành rỗng sau hiệu chỉnh.** [MET-01](../processing/metrics_job/runner.py#L129) trả về trước khi ghi nếu toàn bộ đầu vào rỗng. Với nhiều tuần, [phạm vi thay thế](../processing/metrics_job/runner.py#L324) chỉ gồm tuần còn trong đầu ra entropy. Theo [DEC-23](agent-tasks/data-pipeline/03-decision-log.md#L260), cần xem xét trường hợp hiệu chỉnh khiến tuần mất dòng cuối. Dữ liệu cũ có thể còn trong cả hai bảng. Đây là phát hiện khi đọc mã, chưa tái hiện trên ClickHouse.

Kiểm thử đề xuất trên cơ sở dữ liệu cô lập gồm hai tuần A và B. Nạp cả hai, loại dòng cuối của A khỏi nguồn rồi tính lại A riêng và A cùng B trong hai lần thử độc lập. Kiểm tra cả file_week_metrics và repo_week_entropy. Phân biệt tuần đã xác nhận rỗng với nguồn đọc thiếu trước khi quyết định xóa dữ liệu.

## Phạm vi xác minh lại

- Frontend chạy `npm.cmd test` đạt 19/19 trong 5 tệp. `tsc --noEmit` thành công.
- Môi trường api/.venv chạy `python -m pytest -p no:cacheprovider tests/api/test_api_unit.py -q` đạt 7/7 với ClickHouse giả lập, có 2 cảnh báo deprecation.
- Chưa chạy lại Spark, Kafka, ClickHouse thật, huấn luyện, benchmark hoặc thử giao diện với API thật. Môi trường processing/.venv thiếu pygments khi khởi động pytest. Các ca ghi phù hợp về mô tả chỉ phản ánh đối chiếu tài liệu và mã nguồn.
