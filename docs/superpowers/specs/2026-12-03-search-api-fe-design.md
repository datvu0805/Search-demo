# Design: Mở rộng Search API + FE đầy đủ + Deploy 1 lệnh (Cách 1 — Full theo spec)

Ngày: 2026-12-03 | Trạng thái: đã duyệt + đã thi công và verify end-to-end (sync 500/500 lag 0, CRUD→CDC→ES, tombstone, web 200)

## 1. Intent & Why

- FE hiện tại chỉ có ô search + `?q=`, bản Docker gọi API 404 (nginx không proxy), connector phải đăng ký tay → chưa demo live được.
- Mục đích: mở rộng backend đúng spec phỏng vấn + FE 2 trang hoàn chỉnh + `docker compose up --build` chạy 1 phát.

## 2. Goals / Non-goals / Anti-goals

**Goals:**
- `GET /api/products/search?q=&category=&minPrice=&maxPrice=&inStock=&sort=&page=&size=` query từ ES, có phân trang thật.
- `DELETE /api/products/{id}`, `GET /api/health/sync-status` (count PG vs ES).
- Consumer giữ `stock` khi product-event đến (đọc doc cũ / enrich gRPC), inventory-event partial-update không tạo doc ma, xử lý delete cả 2 chiều.
- FE: trang search (search + filter danh mục/giá/còn hàng + sort + phân trang + badge "vừa lưu, đợi vài giây") + trang admin (CRUD sản phẩm, nhập kho).
- Fix nginx proxy `/api → product-service:8081` trong image `web`.
- Tự động đăng ký 2 connector Debezium khi `docker compose up` (service init chạy script có sẵn).
- Seed demo ~500 bản ghi + README cập nhật cách chạy.

**Non-goals:**
- Không auth, không giỏ hàng/order.
- Không analyzer tiếng Việt nâng cao (giữ standard, ghi rõ giới hạn).
- Không DLQ/retry cầu kỳ — chỉ log + ghi chú hướng xử lý (phỏng vấn kể bằng lời).

**Anti-goals:**
- FE lọc client-side giả vờ là filter server (cách 2) — cấm.
- Thêm bước thủ công ngoài `docker compose up --build`.

## 3. Constraints

- Giữ stack: Java 21 + Boot 3.2.x hiện có (ghi chú lệch spec Java 17, không hạ version trong đợt này).
- Giữ contract topic Debezium `dbserver1.public.products`, `dbserver2.public.inventory`.
- Windows + Docker Desktop, laptop 16GB.

## 4. Approaches (đã cân nhắc, bạn chốt Cách 1)

- **Cách 1 — Full theo spec (ĐÃ CHỌN):** mở rộng API + FE full + fix deploy. Đắt nhất nhưng demo trọn vẹn.
- Cách 2 — Giữ API nguyên, FE tối thiểu (loại: sai spec, lộ khi hỏi sâu).
- Cách 3 — FE full fallback client-side, backend dần (loại: code 2 đường, rối).

## 5. Thiết kế chi tiết (để cho Builder)

**Backend product-service:**
- `ProductController`: mở rộng `/search` dùng `NativeQuery` (multi-match `name^2,description` + term filter `category` + range `price` + term/exists `stock` cho `inStock` + sort `price/updatedAt` + `Pageable`); thêm `@DeleteMapping`; thêm `SyncStatusController` (`GET /api/health/sync-status` trả `{pgCount, esCount, lag}`).
- Validation `ProductRequest` (`@NotBlank name`, `@Positive price`).
- `CdcConsumer.onProduct`: load doc ES cũ giữ `stock` (hoặc gọi gRPC `GetStock` khi doc chưa có); parse `updatedAt` từ payload Debezium thay vì `Instant.now()`, bỏ qua event cũ hơn doc hiện tại; `price` giữ BigDecimal→double có ghi chú.
- `CdcConsumer.onInventory`: partial-update không upsert doc ma (tắt `withDocAsUpsert` hoặc guard tồn tại); xử lý `op=d` (set `stock=0`).
- Proto: giữ `GetStock`, ghi chú `ListStocks` hoãn (không dùng đến trong đợt này).

**Frontend (`web/`):**
- Giữ Vite + React. Thêm `nginx.conf` (`location /api/ → product-service:8081`) + sửa `Dockerfile` copy conf.
- `App.jsx` tách: `SearchPage` (ô search, select category, min/max price, checkbox còn hàng, select sort, phân trang prev/next, badge trễ sau POST) + `AdminPage` (table sản phẩm, form tạo/sửa, nút xóa, form nhập kho gọi `inventory-service` qua proxy `/api/inventory` — cần thêm proxy tương ứng trong nginx).
- Vite proxy dev bổ sung `/api/inventory → localhost:8082` cho đồng bộ.

**Deploy:**
- `docker-compose.yml`: thêm service `debezium-init` (image `curlimages/curl`, đợi Connect healthy rồi POST 2 connector JSON tách từ `register-connectors.sh`); `web` phụ thuộc `product-service`.
- Seed: `CommandLineRunner` profile `demo` trong product-service sinh ~500 sản phẩm ngẫu nhiên (chỉ khi bảng trống).

## 6. Builder check (tự đọc vai builder, subagent 429 nên không dispatch được)

- Hỏi: sort `price` trên field `Double` hiện tại OK? → Có, giữ.
- Hỏi: `inStock` định nghĩa `stock > 0`? → Có, chốt.
- Hỏi: sync-status count ES qua `ElasticsearchOperations.count`? → Có.
- Không còn câu hỏi chặn nào cho bạn — các chốt trên là quyết của tôi, bạn sửa khi đọc doc này.
