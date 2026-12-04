# Versioned Index + gRPC Backfill Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Khung versioned index generic (env `ES_INDEX_VERSION`, ở yên v2 lần này) + đường ghi qua write-alias; backfill DB-to-ES bằng gRPC streaming làm đường chính (REST/`_reindex` fallback); đối soát mẫu ngẫu nhiên chi tiết từng field.

**Architecture:** `IndexInitializer` đọc version từ env, đảm bảo cả `products-read` + `products-write` trỏ vN; `ProductIndexService` ghi qua write-alias. Proto mới: `product.proto` (product-service server `StreamProducts`) + `GetStocks` bulk trong `inventory.proto`; copy proto sang search-indexer theo pattern `inventory.proto` đã có 3 bản. `BackfillRunner` (profile `backfill`) stream → ghi bulk → dry-run được. Reconcile chuyển sang sample ngẫu nhiên + chi tiết field.

**Tech Stack:** Java 21, ES 8.7.0, gRPC (protobuf-maven-plugin 0.6.1, grpc-spring-boot-starter), spring-kafka lag đã có, JUnit 5.

**Spec:** `docs/superpowers/specs/2026-12-04-search-hardening-design.md` (mục 4)

## Global Constraints

- Java 21; ES 8.7.0; lần này `ES_INDEX_VERSION` default `"2"` — KHÔNG tạo v3, KHÔNG cắt alias thật (verify bằng dry-run).
- Alias đọc `products-read` (product-service đã dùng); thêm alias ghi `products-write`; switch 2 alias atomically trong cùng một actions batch.
- Proto copy 3 module như `inventory.proto` hiện tại (product-service, inventory-service, search-indexer mỗi bên một bản + gen code riêng).
- Ngưỡng lag default 100, K=3 vòng liên tiếp, env override được; reconcile sample cap 500 như hiện tại.

## Review Focus

- App khởi động khi env version trỏ index chưa tồn tại: tự tạo + KHÔNG switch alias bừa (chỉ gắn alias khi verify xong).
- Write-alias chưa tồn tại lúc indexer ghi (deploy lệch thứ tự): ghi fail loud, không rơi về tên cứng.
- Stream gRPC ngắt giữa chừng: backfill resume được theo `last_id` (checkpoint theo id, rerunnable).
- Reconcile khi inventory-service chậm: giữ budget 3s/20-id hiện tại, timeout tính là unknown không tính lệch.
- `ReconcileReport` thêm field: controller/FE cũ vẫn parse được (thêm field cộng, không đổi field cũ).

---

### Task 1: Version generic + write-alias (không bump)

**Files:**
- Modify: `search-indexer/.../init/IndexInitializer.java` (đọc `ES_INDEX_VERSION` default `"2"`; `WRITE_ALIAS="products-write"`; đảm bảo cả 2 alias trỏ vN sau verify; tái dùng `buildSettings/reindex` cho mọi N).
- Modify: `search-indexer/.../service/ProductIndexService.java` (`PRODUCTS = IndexCoordinates.of("products-write")`; mọi `es.get/save/delete` truyền coords write-alias — `get(id, class, coords)`, `save(doc, coords)`, `delete(id, coords)`).
- Test: manual (khởi động indexer local, `curl ES/_alias/products-*` assert cả 2 alias → `products-v2`).

**Interfaces:**
- Consumes: không (độc lập, nhưng plan atomic-updates cũng sửa `ProductIndexService` → chạy plan đó TRƯỚC, task này rebase sau).
- Produces: `public static final String WRITE_ALIAS`; version mục tiêu `resolveTargetVersion()` (package-visible để test).

- [ ] **Step 1: Sửa `IndexInitializer` + `ProductIndexService` theo trên.**
- [ ] **Step 2: Khởi động product-service + search-indexer local, Expected: cả 2 alias trỏ `products-v2`, CDC 1 product mới vẫn sync (doc xuất hiện khi đọc qua alias).**
- [ ] **Step 3: Commit.**

### Task 2: gRPC streaming backfill (proto + server + client)

**Files:**
- Create: `product-service/src/main/proto/product.proto` (`service ProductService { rpc StreamProducts(StreamRequest) returns (stream ProductMessage); }`, message đủ field CDC `after` + `attributes` JSON string + `updatedAt` millis).
- Create: `product-service/.../grpc/ProductGrpcService.java` (server: page theo id ASC, `pageSize` từ request, tối đa 500).
- Modify 3 bản `inventory.proto` (thêm `rpc GetStocks(GetStocksRequest{repeated int64 product_ids}) returns (GetStocksResponse{repeated StockEntry{int64 product_id, int32 quantity, string warehouse_id}})`), implement `getStocks` trong `InventoryGrpcService` (inventory-service).
- Copy `product.proto` sang search-indexer; regenerate (`mvn generate-sources`).

**Interfaces:**
- Consumes: `ProductRepository` (product-service), `InventoryService.getQuantityOrZero` + warehouse (inventory-service — warehouse hiện default `kho-chinh`, giữ nguyên).
- Produces: client stub dùng được từ search-indexer: `StreamProducts` iterator + `GetStocks` bulk (batch 100 id).

- [ ] **Step 1: Viết proto + server hai bên, gen code 3 module PASS (`mvn -pl product-service,inventory-service,search-indexer generate-sources`).**
- [ ] **Step 2: Verify tay: gọi `StreamProducts` (grpcurl hoặc test client) trả đủ field 1 product mẫu; `GetStocks` với 3 id trả đúng qty.**
- [ ] **Step 3: Commit.**

### Task 3: `BackfillRunner` (profile `backfill`, dry-run được, resume theo id)

**Files:**
- Create: `search-indexer/src/main/java/com/demo/indexer/backfill/BackfillRunner.java` (ApplicationRunner, `@Profile("backfill")`; env `BACKFILL_TARGET_VERSION`, `BACKFILL_DRY_RUN=true/false`, `BACKFILL_FROM_ID` checkpoint).
- Test: `search-indexer/src/test/java/com/demo/indexer/backfill/BackfillRunnerTest.java` (mock stub stream 3 product + mock bulk stock, dry-run assert đếm đúng 3 và KHÔNG gọi ES write).

**Interfaces:**
- Consumes: stub gRPC Task 2; `IndexInitializer` builders (tách `createVersionedIndex(version)` package-visible để tái dùng) hoặc tạo index qua `es.indexOps` trực tiếp.
- Produces: chạy `SPRING_PROFILES_ACTIVE=backfill BACKFILL_TARGET_VERSION=v2-test BACKFILL_DRY_RUN=true` in ra counts, exit 0; dry-run=false ghi bulk (`BulkRequest`, batch 500) vào index target.

- [ ] **Step 1: Viết failing test dry-run (mock stream + assert không có ES write, counts đúng).**
- [ ] **Step 2: Run, Expected: FAIL.**
- [ ] **Step 3: Implement runner: stream → batch 100 → bulk stock → bulk ES (hoặc đếm khi dry-run) → log checkpoint `last_id` mỗi batch để resume.**
- [ ] **Step 4: Run test PASS; chạy dry-run thật trên dev (`BACKFILL_DRY_RUN=true`), Expected: counts khớp `SELECT COUNT(*)`.**
- [ ] **Step 5: Commit.**

### Task 4: Reconcile mẫu ngẫu nhiên + chi tiết field

**Files:**
- Modify: `product-service/src/main/java/com/demo/product/dto/ReconcileReport.java` (thêm `List<FieldMismatch> details`, record `FieldMismatch(String productId, List<String> fields)`; giữ nguyên 5 field cũ + thứ tự).
- Modify: `product-service/src/main/java/com/demo/product/service/SyncStatusService.java` (`reconcile`: sample ngẫu nhiên — page offset ngẫu nhiên thay vì newest-N; `matches` trả về list field lệch trong `{price, category, brand, stock, stockTotal, updatedAt}`, so thêm `stockByWarehouse` tổng và `updatedAt` millis; giữ budget 3s/20-id cho stock check).
- Test: `product-service/src/test/java/com/demo/product/service/SyncStatusServiceTest.java` (fake repository? dùng Mockito `ProductRepository` + mock `ElasticsearchOperations.multiGet`; case lệch giá, lệch tồn, lệch tổng nested → `details` chỉ đúng field).

**Interfaces:**
- Consumes: `ProductRepository`, `ElasticsearchOperations` (đã inject).
- Produces: `ReconcileReport(pgTotal, esTotal, gap, checked, mismatchedProductIds, details)`; controller `SyncStatusController` không đổi code.

- [ ] **Step 1: Viết failing test** — doc ES sai giá nhưng đúng tồn → details = `["price"]`, id vẫn trong mismatched:
```java
@Test
void reconcile_reportsMismatchedFields() {
    // pg product price 100, es doc price 120, stock khớp
    ReconcileReport r = service.reconcile(10);
    assertThat(r.mismatchedProductIds()).contains("7");
    assertThat(r.details()).extracting(FieldMismatch::productId).contains("7");
}
```
- [ ] **Step 2: Run, Expected: FAIL.**
- [ ] **Step 3: Implement** (random sample: `long total=count(); offset random; findAll(PageRequest.of(offset/size...))` — tối thiểu: random page trong tổng số page; `matches` → `mismatchedFields(p, d)`).
- [ ] **Step 4: Run full `mvn -pl product-service test` PASS; gọi `/reconcile?sampleSize=20` tay trên dev, Expected: JSON có `details`, sửa tay 1 giá trong ES → id đó xuất hiện với `["price"]`.**
- [ ] **Step 5: Commit.**

## Self-Review

1. **Spec coverage:** versioned generic + write-alias ✓ (T1); gRPC streaming đường chính + REST/`_reindex` fallback ✓ (T2–T3, fallback REST dùng endpoint hiện có, `_reindex` dùng code `reindexV1toV2` tổng quát hóa); lag/error/DLQ metrics ✓ (giữ `lag()/stats()` + counter T2 plan DLQ + thêm `es.index.failures` ở catch của update — bổ sung trong T1 khi sửa ProductIndexService); reconcile mẫu phát hiện sai giá/tồn khi count bằng ✓ (T4).
2. **Step scan:** mỗi step một hành động check được; body proto/server do signature + test quyết.
3. **Type consistency:** `WRITE_ALIAS`, `ES_INDEX_VERSION`, `StreamProducts/StreamRequest/ProductMessage`, `GetStocks`, `FieldMismatch`, `BACKFILL_*` dùng nhất quán.
4. **Review Focus:** 5 dòng đều có bước xử lý (version lạ, alias thiếu, stream ngắt, stock timeout, record tương thích).
5. **Proportion:** plan ngắn hơn spec, không transcript body server gRPC.

**Lưu ý thứ tự:** chạy 3 plan kia trước (đặc biệt atomic-updates cũng sửa `ProductIndexService`), plan này cuối cùng.
