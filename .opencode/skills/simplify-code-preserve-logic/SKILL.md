---
name: simplify-code-preserve-logic
description: Làm gọn và refactor code giữ nguyên logic cho mọi module, không giới hạn PySpark. Dùng khi người dùng yêu cầu làm gọn code, viết lại đơn giản, dọn code thừa, bỏ code chỉ phục vụ CLI/tối ưu, refactor giữ nguyên hành vi/output, hoặc so sánh trước-sau refactor. Trigger phrases gồm làm gọn code, viết lại đơn giản, refactor giữ logic, simplify code, clean up code, behavior-preserving refactor.
---

# Làm gọn code, giữ nguyên logic

## Mục đích

Refactor code theo hướng:

- Làm code ngắn hơn, dễ đọc hơn, ít khái niệm trung gian hơn.
- Giữ nguyên hành vi, output, schema, API và các side effect quan trọng.
- Bỏ code chết, code trùng lặp, code chỉ phục vụ CLI/tuning/reporting nếu được phép.
- Thay các đoạn tối ưu hóa lòng vòng bằng cách viết trực tiếp, rõ ý hơn.
- Kiểm chứng bằng baseline trước/sau thay vì chỉ dựa vào việc chạy không lỗi.

Skill này áp dụng cho **mọi module**, mọi ngôn ngữ, mọi tầng: xử lý dữ liệu, API, CLI, thư viện, script, pipeline, test, config.

## Khi nào dùng

Dùng khi người dùng nói hoặc ngụ ý:

- Làm gọn code này.
- Viết lại đơn giản hơn nhưng giữ logic.
- Refactor cho dễ đọc.
- Dọn code thừa, code chết, code chỉ để tối ưu.
- Bỏ CLI/tuning không cần thiết.
- Giữ nguyên output, chỉ đổi cách viết.
- So sánh trước/sau refactor.
- Hợp nhất refactor từ nhánh khác vào nhánh này.

Không dùng skill này khi:

- Người dùng muốn đổi nghiệp vụ, công thức, schema hoặc hành vi.
- Người dùng muốn thêm feature mới.
- Người dùng muốn sửa bug mà nguyên nhân chưa rõ.
- Refactor sẽ làm thay đổi output nhưng chưa được duyệt.

## Hợp đồng bất biến

Trước khi sửa, xác định rõ những gì **không được đổi**:

1. **Output contract**
   - Kiểu dữ liệu, schema, format, thứ tự cột nếu có downstream.
   - Giá trị tính toán, filter, công thức, thứ tự xử lý.
   - Partition, encoding, compression, file layout nếu quan trọng.

2. **Public API**
   - Tên hàm/class, tham số, kiểu trả về.
   - CLI flags, exit code, help text nếu người dùng phụ thuộc.
   - Đường dẫn input/output mặc định.

3. **Error behavior**
   - Loại exception, message quan trọng, điều kiện fail.
   - Không âm thầm bỏ validation nếu chưa được duyệt.

4. **Side effects**
   - Ghi file, gọi mạng, log, metrics, metadata.
   - Không xóa observability/safety check nếu chưa hỏi.

5. **Performance/file layout**
   - Nếu bỏ một dòng tối ưu làm số file tăng mạnh hoặc chậm rõ rệt, phải đo lại.
   - Có thể giữ một tối ưu nhỏ nếu nó ngăn regression thực tế.

## Quy trình chuẩn

### Bước 0 — Chốt phạm vi

Hỏi hoặc xác nhận:

- Được phép bỏ những gì: CLI flags, metadata, logging, validation, code tối ưu?
- Có được đổi public API không?
- Có được đổi output/schema không?
- Có được đổi layout file/thứ tự dữ liệu không?
- Có cần cập nhật test/docs không?
- Có cần so sánh với nhánh khác không?

Nếu người dùng muốn tối giản CLI, chỉ giữ tham số thật sự cần để chọn đầu vào/đầu ra.

### Bước 1 — Tạo baseline

Trước khi sửa:

- Đảm bảo working tree sạch hoặc tạo branch/worktree.
- Chạy test hiện có.
- Nếu chưa có test, viết characterization test/golden snapshot trước.
- Chuẩn bị input mẫu nhỏ nhưng đại diện.
- Ghi lại output hiện tại, số lượng bản ghi/file, checksum/hash/aggregate, schema/format, thời gian chạy nếu có yêu cầu hiệu năng.

Với dữ liệu thật:

- Không ghi đè dữ liệu production.
- Luôn ghi kiểm chứng ra thư mục tạm như tmp/ hoặc data/_refactor_check/, rồi xóa sau.

### Bước 2 — Inventory code

Lập bảng phân loại:

| Loại | Xử lý |
|---|---|
| Logic lõi | Giữ, chỉ refactor cho dễ đọc |
| Validation/nghiệp vụ | Giữ nguyên |
| CLI/tuning | Bỏ nếu được duyệt |
| Metadata/reporting | Bỏ nếu không có downstream |
| Code chết | Bỏ |
| Code trùng lặp | Gộp |
| Tối ưu khó đọc | Refactor hoặc thay bằng cách đơn giản hơn |
| Tối ưu ngăn regression | Giữ, thêm comment ngắn |

Tìm reference trước khi xóa:

    Get-ChildItem -Recurse -Include *.py,*.ts,*.js,*.go,*.rs,*.md -File |
      Select-String -Pattern 'ten_ham|ten_bien|ten_flag'

Kiểm tra cả import, test, docs, script vận hành, CI/config, notebook hoặc command trong README.

### Bước 3 — Thiết kế cách đơn giản hóa

Trước khi sửa, viết ra:

- Hàm/đoạn nào sẽ bị xóa.
- Hàm nào sẽ tách/gộp.
- API/CLI mới.
- Cách giữ nguyên output.
- Cách kiểm chứng.

Ưu tiên:

- Ít abstraction hơn.
- Ít tham số hơn.
- Tên biến/hàm nói rõ ý.
- Một hàm một trách nhiệm.
- Tránh tối ưu sớm.
- Tránh pattern quá thông minh nếu không cần.

### Bước 4 — Implement

Thực hiện từng bước nhỏ:

1. Refactor logic lõi trước, chưa xóa code phụ.
2. Chạy test/baseline sau mỗi bước lớn.
3. Sau khi logic lõi ổn, mới xóa CLI/tuning/metadata.
4. Cập nhật test/docs cùng lúc.
5. Không trộn refactor với thay đổi feature/bugfix.

Khi refactor logic lõi:

- Đặt tên cho invariant khó hiểu.
- Thay cấu trúc dữ liệu trung gian thừa bằng cấu trúc trực tiếp.
- Gộp các vòng lặp/join/transform nếu cùng mục đích.
- Tách hàm nếu một hàm vừa đọc, vừa lọc, vừa join, vừa ghi.
- Comment ngắn ở nơi có thứ tự bắt buộc hoặc edge case.
- Giữ nguyên thứ tự xử lý nếu nó ảnh hưởng kết quả.

### Bước 5 — Cập nhật file liên quan

Kiểm tra và cập nhật test, README/docs, CLI help, config mặc định, script chạy, type hints/docstring, import và dependency.

Không sửa report lịch sử hoặc tài liệu cũ trừ khi được yêu cầu.

### Bước 6 — Kiểm chứng

Tối thiểu:

- Unit test pass.
- Build/compile pass.
- CLI help đúng.
- Output mẫu khớp baseline.

Với logic thuần:

- So sánh output exact.
- Dùng property test nếu có.
- Kiểm tra edge case: rỗng, null, trùng lặp, biên, lỗi.

Với dữ liệu/pipeline:

- So sánh số hàng.
- So sánh sum/min/max các cột số.
- Full outer join theo khóa để tìm dòng thiếu.
- exceptAll hai chiều hoặc diff snapshot.
- So sánh schema và partition.
- Kiểm tra file count/layout nếu vừa bỏ tối ưu ghi.

Với CLI:

- Snapshot help.
- Kiểm tra exit code.
- Kiểm tra input/output mặc định.
- Kiểm tra flag bị bỏ không còn xuất hiện.

Với API:

- Kiểm tra signature.
- Kiểm tra exception/message quan trọng.
- Kiểm tra backward compatibility nếu là thư viện.

### Bước 7 — Báo cáo

Báo cáo ngắn gọn:

- Đã sửa file nào.
- Đã bỏ hàm/flag/code nào.
- Đã làm gọn logic gì.
- Kết quả test.
- Kết quả đối chiếu baseline.
- Điểm lệch so với kế hoạch và lý do.
- Rủi ro còn lại.

## Tiêu chí được xóa code

Chỉ xóa khi có bằng chứng:

- Không được import/gọi ở đâu.
- Không ảnh hưởng output/API/CLI.
- Chỉ phục vụ tuning/reporting/CLI mà người dùng đã đồng ý bỏ.
- Là fallback không bao giờ chạy trên dữ liệu thực tế.
- Là nhánh tối ưu không cần thiết và đã đo không gây regression.
- Là code trùng lặp đã có hàm tương đương.

Không xóa nếu:

- Là validation nghiệp vụ.
- Là safety check quan trọng.
- Là logging/metrics mà vận hành cần.
- Là tối ưu ngăn file explosion, OOM, timeout.
- Chưa chắc downstream có dùng.

## Pattern refactor dễ đọc

- Thay nhiều dict trung gian bằng một lần duyệt có trạng thái rõ ràng.
- Đặt tên event/trạng thái thay vì dùng số 0/1 không giải thích.
- Tách chuẩn hóa/lọc khỏi join/ghi.
- Tách orchestrator khỏi hàm xử lý chi tiết.
- Join theo đầy đủ khóa nghiệp vụ, không chỉ một phần khóa.
- Dùng một action/query để kiểm tra lỗi thay vì hai lần quét.
- Comment các invariant về thứ tự xử lý.
- Giữ một dòng tối ưu thực dụng nếu bỏ nó gây bùng nổ file/thời gian chạy.

## Chuyển refactor từ nhánh khác

1. Xem phạm vi:

    git fetch
    git log --oneline HEAD..origin/<nhanh-khac> -- <duong-dan>
    git diff --stat HEAD...origin/<nhanh-khac> -- <duong-dan>

2. Phân loại commit:

- Refactor cơ học.
- Thay đổi nghiệp vụ.
- Test/docs.
- Generated output/data.

3. Chỉ port code/test/docs. Không copy dữ liệu/generated output.

4. Port từng commit nhỏ hoặc từng cụm logic.

5. Giải quyết conflict theo output contract của nhánh hiện tại.

6. Chạy lại toàn bộ test/baseline trên nhánh hiện tại. Không tin kết quả test từ nhánh cũ.

## Bẫy thường gặp

- Bỏ tối ưu ghi làm số file tăng mạnh.
- Join thiếu khóa làm trộn dữ liệu giữa các entity.
- Đổi thứ tự event/window làm sai kết quả.
- Xóa validation vì trông thừa.
- Xóa metadata/reporting mà downstream vẫn đọc.
- Refactor làm thay đổi exception/message.
- Chỉ so số hàng mà không so giá trị.
- Ghi kiểm chứng đè lên dữ liệu thật.
- Trộn refactor với feature/bugfix.
- Tin rằng test cũ pass là đủ khi chuyển từ nhánh khác.

## Checklist trước khi kết thúc

- [ ] Đã chốt phạm vi và điều được phép thay đổi.
- [ ] Có baseline trước khi sửa.
- [ ] Có test/golden snapshot hoặc kế hoạch so sánh.
- [ ] Không đổi hành vi/output nếu chưa được duyệt.
- [ ] Đã bỏ code chết/CLI/tuning đúng phạm vi.
- [ ] Đã làm gọn logic lõi và thêm comment cho invariant.
- [ ] Đã cập nhật test/docs/CLI.
- [ ] Test pass.
- [ ] Output khớp baseline.
- [ ] Schema/API/partition/exit code khớp.
- [ ] Đã kiểm tra file layout/hiệu năng nếu bỏ tối ưu.
- [ ] Đã xóa dữ liệu kiểm chứng tạm.
- [ ] Đã báo cáo deviation và rủi ro.
