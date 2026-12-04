# Search Quality + Sync Upgrade Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Nâng cấp search (scoring cụm từ/mã/brand, synonym search-time, facet + thuộc tính) và fix đồng bộ (guard inventory bằng ts_ms, đo lag) theo design đã duyệt.

**Architecture:** Mapping ES v2 (`products-v2`, alias `products-read` switch zero-downtime); scoring bổ sung ở query-side cả 2 search service; synonym chuyển sang `search_analyzer`; thuộc tính là cột JSON mới + nested index; guard inventory dùng `payload.ts_ms`; lag gộp vào sync-status.

**Tech Stack:** Java 21, Spring Boot 3.2.5, Spring Data ES (client 8.7), Debezium pgoutput JSON, Kafka.

**Spec:** `docs/superpowers/specs/2026-12-03-search-quality-sync-upgrade-design.md`

## Global Constraints

- ES 8.7.0 + plugin analysis-vietnamese (`vi_tokenizer`) đã cài trong image; không đổi image ES.
- Reads qua alias `products-read`; sort tie-break `pid`, không sort `_id`.
- Millis precision cho mọi giá trị date ghi ES.
- Debezium envelope: consumer nhận `payload` (`{before, after, op, ts_ms, source}`); `ts_ms` nằm ở `payload.ts_ms`.
- Không xóa index v1 trong code; không nuốt lỗi thật trong indexer (ném ra cho retry/DLQ).

## Review Focus

- Query `SP-1` phải trả đúng SP đó đầu tiên, không trả SP khác có số 1 trong mô tả.
- Query synonym `may tinh xach tay` (không dấu) phải ra laptop.
- Event inventory cũ (ts_ms nhỏ) replay sau event mới không được ghi đè stock.
- `attrs=size:M,color:do` lọc AND; facet vẫn trả đủ bucket các giá trị khác.
- Lag endpoint phản ánh đúng khi consumer dừng (gap tăng).

---

### Task 1: ES v2 settings + mapping + synonym mặc định

**Files:**
- Create: `search-indexer/src/main/resources/es/synonyms-default.txt`
- Modify: `search-indexer/src/main/resources/es/products-settings.json`, `search-indexer/src/main/resources/es/products-mapping.json`
- Test: live — tạo index test qua curl, `_analyze` kiểm tra synonym + asciifolding

**Interfaces:**
- Consumes: nothing
- Produces: analyzer `vi_search` (search-time synonym), field `brand_text` (text/vi_standard_fold), field `attributes` (nested `{name,value}` keyword) — dùng ở Task 2, 4.

- [ ] **Step 1: Viết `es/synonyms-default.txt`** với 8 rule đã duyệt (dạng `a, b, c` mỗi dòng).
- [ ] **Step 2: Sửa `products-settings.json`** — thêm analyzer `vi_search` (tokenizer `vi_tokenizer`, filter `lowercase, asciifolding, vi_synonym`) + filter `vi_synonym` dạng `synonym_graph` đọc rule từ file/tài nguyên (đóng gói rule mặc định vào settings lúc tạo index).
- [ ] **Step 3: Sửa `products-mapping.json`** — `name/description/searchText` thêm `"search_analyzer": "vi_search"` (giữ index analyzer `vi_fold`); thêm `brand_text` (text, analyzer `vi_standard_fold`); thêm `attributes` nested `{name: keyword, value: keyword}`.
- [ ] **Step 4: Verify settings/mapping parse được** — kiểm tra JSON hợp lệ + tạo index thử `products-v2-test` bằng curl, `_analyze` với `vi_search`: input `may tinh xach tay` phải ra token `laptop`.
- [ ] **Step 5: Commit** — `git add search-indexer/src/main/resources/es && git commit -m "feat(search): mapping v2 synonym search-time + attributes + brand_text"`

### Task 2: Migration products-v2 + switch alias

**Files:**
- Modify: `search-indexer/src/main/java/com/demo/indexer/init/IndexInitializer.java`
- Test: live — restart indexer, kiểm tra alias `products-read` trỏ `products-v2`, doc count giữ nguyên

**Interfaces:**
- Consumes: Task 1 (settings/mapping v2 files)
- Produces: alias `products-read` → `products-v2` — Task 4-6 đọc/ghi qua alias không đổi.

- [ ] **Step 1: Sửa `IndexInitializer`** — nếu `products-v2` chưa có: tạo từ settings+mapping v2 (+ synonym mặc định + env override như cũ nhưng gắn vào `vi_search` filter), `_reindex` từ `products` sang `products-v2` (rêrunnable: dùng lại nếu v2 có mà alias chưa switch thì reindex tiếp), switch alias `products-read` sang v2. Không xóa v1. Ghi qua `products` giữ nguyên (PRODUCTS coordinate không đổi).
- [ ] **Step 2: Restart search-indexer (docker), verify** — `GET /products-read/_alias`, `count` v2 == v1, search cũ vẫn chạy.
- [ ] **Step 3: Commit** — `git commit -m "feat(search): migrate products-v2 + alias switch zero-downtime"`

### Task 3: Cột attributes cho Product (write-side)

**Files:**
- Modify: `product-service/.../entity/Product.java`, `dto/ProductRequest.java`, `service/ProductService.java`, `seed/SeedRunner.java`
- Test: live — POST sản phẩm có attributes, GET by id thấy attributes; seed rollback-safe (bảng đã có dữ liệu thì không chạy)

**Interfaces:**
- Consumes: nothing
- Produces: CDC `after.attributes` (TEXT JSON map, Debezium serialize thành string) — Task 4 parse.

- [ ] **Step 1: Thêm `attributes` (TEXT, nullable) vào `Product`** + getter/setter; `ProductRequest` thêm `Map<String,String> attributes`; `ProductService.create/update` set attributes (null-safe).
- [ ] **Step 2: Seed — item `thoi-trang` (Áo thun, Giày sneaker) seed kèm `{"size":"M/L/XL","color":"..."}` luân phiên; các ngành khác để null.**
- [ ] **Step 3: Rebuild product-service, verify live** — POST + GET, kiểm tra Kafka topic có field attributes mới.
- [ ] **Step 4: Commit** — `git commit -m "feat(product): attributes JSON cho size/color"`

### Task 4: Document v2 + indexer populate

**Files:**
- Modify: `search-indexer/.../document/ProductDocument.java`, `service/ProductIndexService.java`, `product-service/.../search/ProductDoc.java`
- Test: live — CDC sync doc mới có `attributes` nested + `brand_text`; stale product event bị bỏ qua như cũ

**Interfaces:**
- Consumes: Task 1 (mapping fields), Task 3 (CDC attributes string)
- Produces: doc đầy đủ field — Task 5, 6 query lên.

- [ ] **Step 1: Thêm `brandText` + `attributes` (nested list-of-map) vào `ProductDocument` và `ProductDoc`.**
- [ ] **Step 2: `ProductIndexService.applyProductEvent`** — parse `after.attributes` (string JSON map → list `{name,value}`; lỗi parse → rỗng + warn, không chặn sync); `brandText = brand`.
- [ ] **Step 3: Rebuild indexer, verify live** — sửa 1 SP qua API, đọc doc ES (`GET /products/_doc/{id}`) thấy đủ field mới; brand_text đúng.
- [ ] **Step 4: Commit** — `git commit -m "feat(indexer): populate attributes + brand_text"`

### Task 5: Scoring cụm từ + mã + brand (cả 2 search path)

**Files:**
- Modify: `product-service/.../service/ProductSearchService.java`, `service/CursorSearchService.java` (cùng shape query)
- Test: live — `q="Laptop Demo 5"` exact phrase đứng đầu; `q=5`/`SP-5` pid exact đứng đầu; `q=samsung` brand samsung lên trước

**Interfaces:**
- Consumes: Task 4 (`brand_text`)
- Produces: thứ tự relevance mới — Task 6 giữ nguyên shape bool (filter + should).

- [ ] **Step 1: `ProductSearchService`** — thêm `should`: `match_phrase name^6`, `match_phrase searchText^3`, `term pid^10` khi query khớp `^(sp-)?\d+$` (normalize trim + uppercase), `match brand_text^2`.
- [ ] **Step 2: `CursorSearchService.buildQuery`** — cùng `should` như trên (filter giữ nguyên).
- [ ] **Step 3: Rebuild product-service, verify 3 case rank live.**
- [ ] **Step 4: Commit** — `git commit -m "feat(search): scoring phrase + pid + brand"`

### Task 6: Facet + lọc attrs (cả 2 search path)

**Files:**
- Modify: `dto/SearchPage.java`, `dto/CursorPage.java` (thêm facets), `service/ProductSearchService.java`, `service/CursorSearchService.java`, `controller/ProductController.java`
- Test: live — `attrs=size:M` lọc đúng; response có `facets.brand/category/attributes`

**Interfaces:**
- Consumes: Task 4 (nested attributes), Task 5 (bool shape)
- Produces: API `attrs` param + `facets` response — FE/web dùng.

- [ ] **Step 1: DTO facets** — record `Facets(Map<String,Long> brand, Map<String,Long> category, Map<String,Map<String,Long>> attributes)`; `SearchPage`/`CursorPage` thêm field `facets`.
- [ ] **Step 2: Filter `attrs`** (`size:M,color:do`, AND): nested query per cặp trên `attributes`; áp vào cả 2 service + controller params.
- [ ] **Step 3: Aggs** — terms `brand` (20), `category` (20), nested `attributes` → terms `attributes.name` → terms `attributes.value`; parse vào `Facets` (suggest giữ nguyên, không facets).
- [ ] **Step 4: Rebuild + verify live** — lọc + facet shape đúng; không attrs thì facet vẫn đủ.
- [ ] **Step 5: Commit** — `git commit -m "feat(search): facet + loc attrs"`

### Task 7: Guard inventory bằng ts_ms

**Files:**
- Modify: `search-indexer/.../service/ProductIndexService.java` (`applyInventoryEvent`)
- Test: live — bắn lại event inventory cũ (ts_ms nhỏ) vào topic, stock không đổi

**Interfaces:**
- Consumes: payload có `ts_ms` (sẵn, không đổi consumer).
- Produces: stock ordering đúng — Task 8 reconcile kiểm tra.

- [ ] **Step 1: Sửa `applyInventoryEvent`** — `eventVersion = payload.ts_ms` (fallback `source.ts_ms`, fallback row time, fallback now); skip khi `<= existing.stockVersion`; `updatedAt = eventTime` thay vì now. Dùng chung helper với nhánh product.
- [ ] **Step 2: Rebuild indexer, verify live** — cập nhật tồn 1 SP, replay event cũ (dùng DlqService replay hoặc produce tay message cũ), stock giữ giá trị mới.
- [ ] **Step 3: Commit** — `git commit -m "fix(indexer): guard inventory bang ts_ms"`

### Task 8: Lag vào sync-status + reconcile so stock

**Files:**
- Modify: `product-service/.../dto/SyncStatus.java`, `service/SyncStatusService.java` (+ Kafka AdminClient/consumer offsets cho group `search-indexer`)
- Test: live — `sync-status` có lag per-topic; dừng indexer 1 phút → lag tăng; reconcile bắt lệch stock

**Interfaces:**
- Consumes: Task 7 (stock đúng).
- Produces: quan sát được — demo phỏng vấn.

- [ ] **Step 1: Mở rộng `SyncStatus`** — thêm `consumerLag` (map topic→lag), `dlqPending` (best-effort, lỗi → -1, không chặn response); `reconcile.matches` so thêm `stock`.
- [ ] **Step 2: Tính lag** — endOffset − committed của group `search-indexer` trên 2 topic CDC (dùng AdminClient + committed offsets; consumer group có thể chưa commit hết partition → thiếu coi như 0).
- [ ] **Step 3: Rebuild + verify live** — stop indexer, tạo SP mới, lag tăng; start lại, lag về 0; reconcile phát hiện lệch stock khi sửa tồn trực tiếp.
- [ ] **Step 4: Commit** — `git commit -m "feat(ops): lag consumer + reconcile stock"`

### Task 9: Tổng kiểm + khóa nhánh

**Files:** none (verification only)
- [ ] **Step 1: Rebuild full 2 service qua docker, chạy lại toàn bộ case Task 1-8 (rank, synonym không dấu, facet, stale event, lag).**
- [ ] **Step 2: Ghi kết quả vào ledger, xóa ledger, báo hoàn thành.**
