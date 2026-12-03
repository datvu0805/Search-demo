# Design: Demo Search Sản Phẩm — CQRS + CDC + Kafka + Elasticsearch (Java + Spring Boot)

Ngày: 2026-12-03 | Trạng thái: chờ duyệt

## 1. Intent & Why

- Bạn muốn một **demo chạy thật** (không phải slide, không phải mock) để **mang đi phỏng vấn backend**.
- Demo chứng minh hiểu: tách read/write theo **CQRS**, đồng bộ read-model qua **CDC (Debezium) → Kafka → Elasticsearch**, search nhanh trên ES.
- Thành công = `docker compose up` là chạy live được trước mặt người phỏng vấn, và kể được câu chuyện: "ghi vào DB thế nào, dữ liệu chảy tới ES ra sao, lỗi thì xử lý sao".

## 2. Goals / Non-goals / Anti-goals

**Goals:**
- CRUD sản phẩm (tên, mô tả, giá, tồn kho, danh mục, ảnh/url demo) ghi vào Postgres (write model).
- CDC tự động bắt thay đổi Postgres → Kafka topic → consumer đẩy vào Elasticsearch (read model).
- API search: full-text tên/mô tả (tiếng Việt cơ bản), filter danh mục + khoảng giá, sort giá/mới nhất, phân trang.
- UI tối giản: 1 trang danh sách + ô search + filter, 1 trang/form thêm-sửa sản phẩm, hiển thị được "độ trễ đồng bộ" (vừa lưu xong → search thấy sau vài giây).
- Chạy 1 lệnh duy nhất; có seed data ~500–2000 sản phẩm; có README kể chuyện phỏng vấn + Q&A xoáy.

**Non-goals:**
- Không auth phức tạp (dùng 1 user demo hoặc bỏ auth).
- Không thanh toán, giỏ hàng, order thật.
- Không deploy cloud/K8s, không benchmark tải lớn.
- Không xử lý tiếng Việt nâng cao (gợi ý từ khóa, synonyms) ngoài analyzer cơ bản.

**Anti-goals (thế nào là thất bại dù code chạy):**
- Ghi thẳng từ API vào ES (mất ý nghĩa CDC/CQRS) — cấm.
- Demo chỉ chạy trên máy tác giả, sang máy khác là chết.
- Search chậm hoặc kết quả sai lệch kéo dài mà không giải thích được eventual consistency.

## 3. Constraints

- Máy demo: Windows 11, cần Docker Desktop. Tất cả chạy bằng **một lệnh `docker compose up --build`** (bạn chốt full Docker Compose).
- Ưu tiên chạy được trên laptop 16GB RAM: ES single-node, Kafka KRaft single-broker (không Zookeeper).
- Java 17+ (LTS), Spring Boot 3.x, Maven. Frontend React/Vite container riêng. gRPC dùng grpc-spring-boot-starter + protobuf.

## 4. Approaches đã cân nhắc (bạn đã chọn)

- **1A — Full CDC thật (ĐÃ CHỌN):** API → Postgres → Debezium → Kafka → Consumer → ES. Chuẩn nhất để phỏng vấn, giá là setup nặng.
- 1B — Bỏ Debezium, API tự đẩy Kafka (loại).
- 1C — Không Kafka/CDC (loại).

Stack bạn chốt: **Java + Spring Boot**, combo **1A + 2B + 3B + 4A** (xem mục 5).

## 5. Thiết kế đã chốt (theo ý bạn) + đề xuất của tôi (ghi rõ)

**Bạn chốt:**
- Backend: Java + Spring Boot 3, Maven.
- Kiến trúc: CQRS + ES + CDC + Kafka + DB, full Docker Compose.
- (2B) Frontend React/Vite riêng, không dùng Thymeleaf.
- (3B) Tách microservice: có `product-service`, `inventory-service`, `search-indexer` riêng; luồng chuẩn nhưng không cầu kì; dùng **gRPC để lấy thông tin + message (Kafka) cho search**.
- (4A) Kafka KRaft single-broker (không Zookeeper).

**Tôi đề xuất chi tiết (bạn sửa nếu sai):**
- `product-service`: REST CRUD sản phẩm (tên, mô tả, giá, danh mục) → Postgres riêng (`productdb.products`). Không chứa tồn kho, chỉ giữ `productId`.
- `inventory-service`: quản lý tồn kho → Postgres riêng (`inventorydb.inventory`, gồm `productId, quantity, updatedAt`) + **gRPC server** `InventoryService.GetStock(productId)` và `ListStocks`. REST tối thiểu để nhập/xuất kho cho demo.
- Luồng write: UI → `product-service` ghi Postgres; UI nhập kho → `inventory-service` ghi Postgres.
- Luồng CDC → search: Debezium bắt 2 bảng (`productdb.products`, `inventorydb.inventory`) → Kafka topics `dbserver1.public.products`, `dbserver1.public.inventory` → `search-indexer` consume cả 2, join theo `productId` (giữ state trong memory/ES), **gọi gRPC sang inventory-service để đối chiếu/enrich tồn kho khi cần**, rồi ghi vào ES index `products` (gồm `name, description, category, price, stock, updatedAt`).
- `search-indexer`: service Spring Boot riêng, không REST public, chỉ chạy Kafka listener + ES client + gRPC client. Có DLQ topic `search.products.dlq`.
- `search-api` (đặt trong `product-service` cho gọn, hoặc gateway nhỏ): `GET /api/products/search?q=&category=&minPrice=&maxPrice=&inStock=&sort=&page=&size=` đọc từ ES. `GET /api/products/{id}` đọc DB để đối chiếu eventual consistency.
- Frontend (`web/` React+Vite): 1 trang search (ô search + filter danh mục/giá/còn hàng + sort + phân trang, hiện badge "đồng bộ sau ~giây"), 1 trang quản trị (CRUD sản phẩm, nhập kho). Gọi thẳng 2 service qua REST.
- Seed: mỗi service tự seed ~500–1000 bản ghi demo lúc khởi động (profile `demo`).
- Observability demo: endpoint `/api/health/sync-status` so sánh count Postgres vs ES + consumer lag log.

## 6. Phần để cho Builder (plan chi tiết quyết)

- Version chốt: Java 17, Spring Boot 3.2.x, ES 8.x single-node, Debezium 2.5+, Kafka 3.7 KRaft, React 18 + Vite.
- File `.proto` cho inventory gRPC (tên package, field).
- Debezium connector config cho 2 DB (slot name, topic prefix riêng).
- ES mapping + analyzer tiếng Việt cơ bản (standard, ghi rõ giới hạn).
- Update/delete: hard-delete + tombstone → xóa doc ES; update inventory chỉ patch field `stock`.
- Retry/backoff + DLQ + idempotent (upsert theo `productId`, version theo `updatedAt`).
- `docker-compose.yml` gồm: productdb, inventorydb, kafka, debezium-connect, elasticsearch, product-service, inventory-service, search-indexer, web (+ kibana optional, tắt mặc định cho nhẹ).
- README phỏng vấn: sơ đồ luồng + Q&A xoáy.

---
**Duyệt:** nếu bạn OK với mục 2–5, nói "duyệt" để tôi chuyển sang lập plan thi công chi tiết.
