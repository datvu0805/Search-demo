# Atomic Index Updates Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Product và inventory CDC event cập nhật ES theo nhóm trường bằng scripted update có version-guard, không còn read-modify-write mất update.

**Architecture:** Tách `EsUpdateScripts` (sinh Painless `Script` + params, unit-test được không cần ES) khỏi `ProductIndexService` (gọi `ElasticsearchClient.update` với `retry_on_conflict=3` và `upsert` doc đầy đủ). Guard `productVersion`/`stockVersion` nằm trong script.

**Tech Stack:** Java 21, Elasticsearch Java client 8.7.0, Spring Data Elasticsearch, JUnit 5 + Mockito (thêm `spring-boot-starter-test` scope test).

**Spec:** `docs/superpowers/specs/2026-12-04-search-hardening-design.md` (mục 1)

## Global Constraints

- Java 21 (`maven.compiler.source/target=21`).
- ES 8.7.0 + analysis-vietnamese plugin; index v2, KHÔNG bump version lần này.
- Debezium envelope `{payload:{op, after, before, ts_ms, source}}`; version event = `tsMsOf` đã có (payload.ts_ms → source.ts_ms → updatedAt → now).
- Alias đọc `products-read`; ghi giữ nguyên `products-v2` (plan versioned-index đổi sang write-alias sau, chạy plan này trước).
- Sort tie-break `pid`, không sort `_id` (không liên quan task này, ghi để khỏi phá).

## Review Focus

- Event delete (`op=d`) đến giữa lúc update đang retry: doc bị xóa không được sống lại từ upsert — `update` không upsert khi 404 delete-race phải bỏ qua như hiện tại.
- Product event đến trước khi doc tồn tại mà enrich stock fail: upsert phải ghi được với stock null, inventory event sau patch tiếp.
- Attributes rỗng vs null: script phải giữ nguyên tắc `parseAttributes` hiện tại (list rỗng, không null).
- Price `after.price` thiếu (snapshot lạ): giữ `0` như hiện tại, không để script ghi null vào double.
- Hai product event cùng `ts_ms` (cùng ms): arrival sau thắng — script dùng `>` nghiêm ngặt, bằng nhau thì vẫn ghi (last-write-wins), không skip.

---

### Task 1: `EsUpdateScripts` — sinh Painless script + params

**Files:**
- Create: `search-indexer/src/main/java/com/demo/indexer/service/EsUpdateScripts.java`
- Test: `search-indexer/src/test/java/com/demo/indexer/service/EsUpdateScriptsTest.java`

**Interfaces:**
- Consumes: `ProductDocument` (đọc field cho upsert — task 2 dùng).
- Produces: `static Script productScript(Map<String,Object> params)` (guard `params.pv > ctx._source.productVersion ?: -1`, cập nhật nhóm product-fields + `productVersion` + `updatedAt`); `static Script stockScript()` (guard `params.sv`, gộp entry theo `params.warehouseId`, `stock = sum(qty)`); `static Map<String,Object> productParams(...)`; `static Map<String,Object> stockParams(...)`.

- [ ] **Step 1: Thêm `spring-boot-starter-test` (scope test) vào `search-indexer/pom.xml` nếu chưa có; chạy `mvn -pl search-indexer dependency:resolve` PASS.**
- [ ] **Step 2: Viết failing test** — `productScript` chứa guard version và set đủ field:
```java
@Test
void productScript_guardsByProductVersion() {
    String src = EsUpdateScripts.productScript(Map.of()).inline().source();
    assertThat(src).contains("productVersion");
    assertThat(src).contains("params.pv");
}
@Test
void stockScript_mergesWarehouseEntry() {
    String src = EsUpdateScripts.stockScript().inline().source();
    assertThat(src).contains("stockByWarehouse");
    assertThat(src).contains("stockVersion");
}
```
- [ ] **Step 3: Run test, Expected: FAIL (`EsUpdateScripts` chưa tồn tại).**
- [ ] **Step 4: Implement `EsUpdateScripts` với 4 static method trên; script product cập nhật đúng nhóm product-fields (name, description, searchText, nameNoaccent, brand, brand_text, attributes, price, category) — KHÔNG chạm nhóm stock; script stock ngược lại.**
- [ ] **Step 5: Run `mvn -pl search-indexer test -Dtest=EsUpdateScriptsTest`, Expected: PASS.**
- [ ] **Step 6: Commit** (`git add` 2 file, `git commit -m "feat(indexer): scripted ES update scripts with per-source version guard"`).

### Task 2: `ProductIndexService` dùng scripted update + upsert

**Files:**
- Modify: `search-indexer/src/main/java/com/demo/indexer/service/ProductIndexService.java`
- Test: `search-indexer/src/test/java/com/demo/indexer/service/ProductIndexServiceScriptTest.java` (mock `ElasticsearchClient`, capture `UpdateRequest`, assert script id/params/upsert; dùng Mockito).

**Interfaces:**
- Consumes: `EsUpdateScripts` từ Task 1.
- Produces: `applyProductEvent(JsonNode)` / `applyInventoryEvent(JsonNode)` giữ nguyên signature, đổi ruột sang `client.update(u -> u.index("products-v2").id(id).script(...).upsert(upsertDoc).retryOnConflict(3))`; 404 trên update (doc chưa có mà upsert bị tắt?) → fallback `index()` doc đầy đủ; delete giữ nguyên.

- [ ] **Step 1: Viết failing test** — product event sinh UpdateRequest có `retryOnConflict(3)` và upsert chứa pid:
```java
@Test
void productEvent_sendsScriptedUpdateWithUpsert() throws Exception {
    // payload after tối thiểu {id:"7", name:"...", brand:"sony", price:100, category:"audio", updatedAt:<ts_ms>}
    service.applyProductEvent(payload);
    ArgumentCaptor<UpdateRequest<Map, ProductDocument>> cap = ...;
    verify(client).update(cap.capture(), eq(Map.class));
    assertThat(cap.getValue().retryOnConflict()).isEqualTo(3);
    assertThat(cap.getValue().upsert().pid()).isEqualTo("7");
}
```
- [ ] **Step 2: Run test, Expected: FAIL (chưa dùng client.update).**
- [ ] **Step 3: Implement:** product branch dựng params từ `after` (tái dùng `parseAttributes`, `stripAccents`, `nullableText`, enrich stock cho upsert qua `fetchInventoryRow`/`fetchStock` như cũ) rồi `client.update`; inventory branch dựng `stockParams(warehouseId, qty, eventVersion)` rồi `client.update` (không cần `es.get` nữa); giữ guard arrival/implicit qua script; `op=d` giữ nguyên; lỗi `isNotFound` trên delete bỏ qua, lỗi khác ném ra.
- [ ] **Step 4: Run test, Expected: PASS; chạy full `mvn -pl search-indexer test`, Expected: PASS.**
- [ ] **Step 5: Verify tay trên ES local:** seed 1 product, bắn đồng thời update giá (REST product) + update tồn (REST inventory), đọc doc ES assert giữ cả hai; replay event cũ (sửa `ts_ms` nhỏ) assert không đổi. Ghi kết quả vào commit message hoặc PR mô tả.
- [ ] **Step 6: Commit.**

## Self-Review

1. **Spec coverage:** scripted update theo nhóm trường + version riêng ✓ (T1–T2); đồng thời giá+tồn ✓ (verify T2-S5); replay cũ ✓ (guard trong script + Review Focus last-write-wins cùng ms).
2. **Step scan:** mỗi step một hành động + kết quả check được; không body thừa (script Painless do test + signature quyết).
3. **Type consistency:** `Script`, `UpdateRequest<Map, ProductDocument>`, `retryOnConflict(int)` khớp Java client 8.7.
4. **Review Focus:** 5 dòng trên đều có test/verify gắn vào task sở hữu (delete-race → code path + verify tay; enrich-fail → upsert với stock null, test assert upsert không null crash).
5. **Proportion:** plan ngắn hơn spec, không transcript code Painless (implementer viết body từ test).
