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
# - Tab "Tìm kiếm": ô search + gợi ý gõ trước + filter danh mục (từ catalog-service)/thương hiệu/giá/còn hàng/kho + sort + phân trang (+ cursor PIT)
# - Tab "Quản trị": thêm/sửa/xóa sản phẩm (slug lạ bị chặn 400), nhập kho, đối soát, DLQ & replay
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
| product-service | 8081 | đọc ES 9200, validate slug qua catalog 8085 |
| inventory-service | 8082 | gRPC 9090 |
| catalog-service | 8085 | master data danh mục + thương hiệu (catalogdb 5435) |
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

## Catalog-service (master data, kiểu catalog e-commerce)

- `catalog-service` (:8085, DB `catalogdb` :5435) sở hữu danh mục + thương hiệu.
  product-service chỉ lưu slug; tạo/sửa SP gọi `GET /api/catalog/validate` để
  fail-fast (slug lạ → 400, khỏi lưu rác vào DB/ES). Catalog unreachable thì
  cho qua + log WARN (fail-open hạ tầng, fail-closed nghiệp vụ).
- Web lấy dropdown danh mục/thương hiệu từ `/api/catalog/*` (fallback cứng
  khi catalog chưa lên); form quản trị cũng vậy.
- Seed sẵn 8 danh mục (2 cấp: gốc + con như Điện thoại/Laptop) và 6 thương hiệu,
  slug khớp với seed sản phẩm và synonym ES.

## Tìm kiếm tiếng Việt (CocCoc tokenizer + học từ e-commerce)

- Elasticsearch 8.7 build kèm plugin `elasticsearch-analysis-vietnamese` 8.7.0 + native lib
  tự biên dịch từ `coccoc-tokenizer` (Docker multi-stage, xem `elasticsearch/Dockerfile`).
- Index `products` dùng analyzer tự định nghĩa `vi_fold` = tokenizer `vi_tokenizer`
  + `lowercase` + `asciifolding` → tách từ ghép chuẩn ("điện thoại" = 1 token),
  gõ có dấu hay không dấu đều ra ("dien thoai" ≡ "điện thoại").
- Query kiểu e-commerce (`ProductSearchService`): multi-match
  `name^3 + searchText + nameNoaccent^2 + name.standard + description`
  với `fuzziness: AUTO` (gõ sai 1-2 ký tự vẫn ra) và `operator: AND`.
  Sort mặc định khi có từ khóa = relevance (điểm ES); thêm `bestseller`
  (tồn nhiều lên trước) và `brand` filter.
- Trang quá sâu (`page*size > 1000`) bị chặn 400: dùng cursor `searchAfter`
  (kèm `page=0`) để đi tiếp — tránh deep-paging lệch/chậm.
- `GET /api/products/suggest?q=` gợi ý gõ trước (prefix trên `name`,
  không cần đổi mapping) — hơn cả e-commerce (bên đó mới khai báo field).
- Mọi đọc/ghi ES đi qua alias `products-read` (tạo lúc indexer khởi động)
  để sau này đổi mapping zero-downtime (tạo index mới + switch alias).
  Đổi mapping/synonym hiện tại = xóa index (hoặc `docker compose down -v`) rồi restart.
- Tồn kho theo từng kho (nested `stockByWarehouse`, kiểu e-commerce):
  mỗi dòng inventory có `warehouseId` (mặc định `kho-chinh`), ES giữ entry
  từng kho + tổng `stock`. Lọc `inStock=true&warehouseId=kho-chinh` chỉ lấy
  hàng còn ở kho đó (nested query, không ảnh hưởng điểm relevance).
- Đối soát read-model: `GET /api/health/reconcile?sampleSize=100` đếm tổng
  PG vs ES + so mẫu price/category/brand từng bản ghi (có nút trên tab Quản trị).
- Cursor PIT: `GET /api/products/search/cursor?...&size=20&cursor=` — trang đầu
  không truyền cursor, các trang sau truyền `nextCursor`; cursor gắn với đúng
  1 bộ lọc (đổi filter/sort thì bỏ cursor). Snapshot PIT 2 phút nên lật nhiều
  trang không trùng/lệch dù có ghi mới giữa chừng; hết trang PIT tự đóng.
- Synonym index-time qua env `SEARCH_SYNONYMS_LINES`
  (ví dụ `"dtdd, dien thoai, smartphone|dt, dien thoai"` trong `docker-compose.yml`);
  đổi synonym = reindex từ đầu. Đồng bộ 2 nguồn product/inventory có
  version-guard (`productVersion`/`stockVersion`) chống event cũ ghi đè.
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
