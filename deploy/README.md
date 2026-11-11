# Hạ tầng Docker Compose - Profile `core`

Thư mục này chứa cấu hình Docker Compose cho hạ tầng tối thiểu của hệ thống phân tích biến động mã nguồn:

| Dịch vụ    | Image                            | Cổng trên host      | Mục đích                                    |
|------------|----------------------------------|---------------------|---------------------------------------------|
| Kafka      | `apache/kafka:3.8.0`             | `9092` (PLAINTEXT)  | Message broker chạy chế độ KRaft, 1 node    |
| ClickHouse | `clickhouse/clickhouse-server:24.3` | `8123` (HTTP), `9000` (Native TCP) | Cơ sở dữ liệu OLAP lưu trữ kết quả phân tích |

Cả hai dịch vụ đều thuộc profile `core`, dùng chung network `analyst-network` và lưu dữ liệu trong Docker volume để không mất khi container bị xóa. Spark (profile `streaming`) không được khởi động ở bước này nhằm tiết kiệm tài nguyên.

## Yêu cầu

- Docker Desktop đang chạy (Docker Engine + Docker Compose v2).
- Các cổng `9092`, `8123`, `9000` chưa bị chiếm trên máy host.

## 1. Chuẩn bị biến môi trường

Sao chép tệp mẫu và chỉnh sửa nếu cần đổi cổng hoặc thông tin đăng nhập:

```bash
cp deploy/.env.example deploy/.env
```

Trên Windows PowerShell:

```powershell
Copy-Item deploy/.env.example deploy/.env
```

Khi không có tệp `deploy/.env`, Docker Compose vẫn dùng các giá trị mặc định trong `docker-compose.yml`.

## 2. Khởi động profile `core`

```bash
docker compose --project-directory deploy --profile core up -d
```

Lần chạy đầu tiên sẽ tải image về máy. Có thể theo dõi tiến trình khởi động bằng:

```bash
docker compose --project-directory deploy --profile core logs -f
```

## 3. Kiểm tra trạng thái

```bash
docker compose --project-directory deploy ps
```

Chờ đến khi cột `STATUS` hiển thị `healthy` cho cả `kafka` và `clickhouse`.

Kiểm tra nhanh bằng tay:

```bash
docker inspect --format "{{.Name}} => {{.State.Health.Status}}" kafka clickhouse
```

## 4. Tạo topic `commits.raw`

Topic này là nguồn dữ liệu cho Spark Structured Streaming. Tạo topic với 1 partition và replication factor 1 (phù hợp cụm 1 node):

```bash
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic commits.raw --partitions 1 --replication-factor 1
```

Kiểm tra topic đã tồn tại:

```bash
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic commits.raw
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
```

## 5. Kiểm tra ClickHouse

```bash
docker exec clickhouse clickhouse-client -q "SELECT 1"
```

Kết quả mong đợi:

```text
1
```

Có thể kiểm tra qua HTTP trên máy host:

```bash
curl http://localhost:8123/ping
```

Kết quả mong đợi: `Ok.`

## 6. Dừng hạ tầng

```bash
docker compose --project-directory deploy --profile core down
```

Lệnh trên giữ nguyên dữ liệu trong volume. Để xóa toàn bộ dữ liệu Kafka và ClickHouse (dùng khi cần làm sạch hoàn toàn):

```bash
docker compose --project-directory deploy --profile core down -v
```

## Ghi chú

- `KAFKA_ADVERTISED_HOST` phải là địa chỉ mà client bên ngoài Docker dùng để kết nối broker. Mặc định `localhost` phù hợp khi chạy công cụ kiểm tra trên máy host. Nếu client là container khác trong cùng network (ví dụ Spark ở profile `streaming`), cần cấu hình thêm listener nội bộ và đặt `KAFKA_ADVERTISED_HOST=kafka`.
- Dữ liệu được lưu trong các volume `github-analyst_kafka_data`, `github-analyst_clickhouse_data`, `github-analyst_clickhouse_log` (tiền tố lấy theo `name` của project trong `docker-compose.yml`).
- Nếu đổi cổng trong `deploy/.env`, cập nhật cả công cụ/ứng dụng kết nối tương ứng.
