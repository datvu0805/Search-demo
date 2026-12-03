# Demo Search Sản Phẩm — CQRS + CDC + Kafka + Elasticsearch (Java + Spring Boot)

Dự án demo chạy thật bằng **1 lệnh Docker Compose**, dùng đi phỏng vấn backend.

## Kiến trúc (combo đã chốt 1A + 2B + 3B + 4A)

```
UI (React) --REST--> product-service --ghi--> Postgres (productdb)
UI (React) --REST--> inventory-service --ghi--> Postgres (inventorydb)

productdb --(Debezium CDC)--> Kafka topic dbserver1.public.products --\
                                                                     +--> search-indexer --ghi--> Elasticsearch
inventorydb --(Debezium CDC)--> Kafka topic dbserver2.public.inventory -/

UI --REST--> product-service --đọc--> Elasticsearch (search)
product-service --gRPC--> inventory-service (lấy tồn kho đối chiếu)
search-indexer --gRPC--> inventory-service (enrich tồn kho)
```

- **CQRS:** WRITE vào Postgres, READ từ Elasticsearch, tách hẳn nhau.
- **CDC:** Debezium đọc WAL Postgres, không đụng code nghiệp vụ.
- **gRPC:** contract chặt cho gọi nội bộ (lấy tồn kho).
- **Message:** Kafka làm đệm + replay khi ES lỗi.

## Chạy demo

```bash
# Khởi động toàn bộ (lần đầu tải image hơi lâu)
docker compose up --build
```

Connector Debezium được `debezium-init` tự đăng ký khi Connect sẵn sàng —
không còn bước thủ công. Lần đầu cả 2 service tự seed ~500 sản phẩm + tồn kho.

# 3. Mở web demo
http://localhost:5173
# - Tab "Tìm kiếm": ô search + filter danh mục/giá/còn hàng + sort + phân trang
# - Tab "Quản trị": thêm/sửa/xóa sản phẩm, nhập kho

# 4. Thử luồng eventual consistency
# - Tab Quản trị: thêm 1 sản phẩm (ghi Postgres)
# - Tab Tìm kiếm: bấm Tìm ngay -> chưa thấy; xem badge "đang đồng bộ"
# - Đợi vài giây, tìm lại sẽ thấy (do CDC chạy ngầm)

# 5. Đối chiếu DB vs ES
# - Chi tiết DB:  http://localhost:8081/api/products/{id}
# - Trạng thái đồng bộ: http://localhost:8081/api/health/sync-status
```

## Cổng các service

| Service | REST | Khác |
|---|---|---|
| product-service | 8081 | đọc ES 9200 |
| inventory-service | 8082 | gRPC 9090 |
| elasticsearch | 9200 | — |
| kafka (host) | — | 29092 |
| debezium connect | 8083 | — |
| web | 5173 | — |

## Lỗi, retry, DLQ, replay (demo vận hành)

- Lỗi tạm thời ES (timeout, 429/502/503/504, mất kết nối): tự retry 3 lần backoff 2s → 4s → 8s.
- Lỗi cứng (JSON hỏng, sai kiểu): vào thẳng DLQ `search.products.dlq`, giữ nguyên event + header
  (topic gốc, exception, message, stacktrace).
- Xem số liệu: tab Quản trị → card "DLQ & Replay", hoặc `GET /api/dlq/stats` (indexer 8084),
  metrics Prometheus ở `/actuator/prometheus`. Tồn > 100 sẽ log WARN.
- Replay: `POST /api/dlq/replay?max=100` (hoặc nút trên FE) — bắn message DLQ mới về đúng topic gốc,
  giữ key nên giữ thứ tự. Chỉ replay event lỗi tạm thời; poison-pill (payload hỏng) replay sẽ vào DLQ lại.
- Thử nhanh: `docker stop elasticsearch` → tạo SP → `docker start elasticsearch` → replay → search thấy.

## Tìm kiếm tiếng Việt (CocCoc tokenizer)

- Elasticsearch 8.7 build kèm plugin `elasticsearch-analysis-vietnamese` 8.7.0 + native lib
  tự biên dịch từ `coccoc-tokenizer` (Docker multi-stage, xem `elasticsearch/Dockerfile`).
- Index `products` dùng analyzer tự định nghĩa `vi_fold` = tokenizer `vi_tokenizer`
  + `lowercase` + `asciifolding` → tách từ ghép chuẩn ("điện thoại" = 1 token),
  gõ có dấu hay không dấu đều ra ("dien thoai" ≡ "điện thoại").
- Index tự tạo lúc indexer khởi động (`IndexInitializer`); đổi mapping = xóa index rồi restart.

## Câu hỏi phỏng vấn thường gặp (học thuộc để demo)

1. **Sao không ghi thẳng vào ES?** — Để write nhanh/ổn định, read scale riêng, có log CDC replay khi ES hỏng.
2. **Lag thì sao?** — UI hiện "vừa lưu, đợi vài giây", API đối chiếu DB vs ES.
3. **Mất message thì sao?** — Kafka giữ offset, consumer replay; upsert theo id + updatedAt nên idempotent.
4. **Sao tách product/inventory?** — Mỗi service 1 DB, gọi nhau qua gRPC contract rõ, search join lúc index.
5. **Update kho có ghi đè mất tên/hay không?** — Không, consumer inventory chỉ partial-update field `stock`.

## Cấu trúc package (mỗi service chia lớp rõ ràng)

- `controller` : nhận REST từ UI, không chứa nghiệp vụ.
- `service`    : nghiệp vụ ghi DB (write-side).
- `repository` : truy cập Postgres (write-model).
- `entity`     : bảng Postgres.
- `dto`        : dữ liệu vào/ra API.
- `grpc`       : server/client gRPC nội bộ.
- `consumer`   : (search-indexer) nghe Kafka.
- `document`   : (search-indexer) document ES (read-model).
