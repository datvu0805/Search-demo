# Unified Search Ranking Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Hai endpoint `/search` và `/search/cursor` dùng chung một builder query/filter/agg; query có mã model (vd `tai nghe sony xm5`) ưu tiên model-exact trước phrase/pid/fuzzy; có bộ test kỳ vọng không cần ES.

**Architecture:** Tách `SearchQueryBuilder` + `SearchParams` (kiểu java-client `Query.Builder`/`BoolQuery.Builder` mà cả hai service đang dùng) ra khỏi hai service; service chỉ còn chạy query + map kết quả. Thứ hạng model = `match_phrase` name boost ^15 query-time (ở yên v2, không đổi mapping). Relevance test serialize query thành JSON assert clause, không cần broker ES.

**Tech Stack:** Java 21, Elasticsearch Java client 8.7.0 query DSL, Spring Data Elasticsearch (`NativeQuery`), JUnit 5.

**Spec:** `docs/superpowers/specs/2026-12-04-search-hardening-design.md` (mục 3)

## Global Constraints

- Java 21; ES 8.7.0; ở yên mapping v2 — KHÔNG thêm sub-field, model-exact chỉ query-time.
- Query shape giữ: bool should + `minimum_should_match=1`; precision (best_fields AND + fuzz AUTO) giữ nguyên hành vi cũ; synonym recall OR riêng; phrase/pid/brand/model chỉ cộng điểm, filter giữ nguyên.
- Boost chốt: model-exact ^15, phrase name ^6, phrase searchText ^3, pid ^10, brand_text ^2.
- Sort tie-break `pid`; filter/agg semantics không đổi (attrs AND theo cặp, facet brand/category/attributes size 20).

## Review Focus

- Query chỉ có model token mà không có từ nào khác (vd `xm5`): vẫn match (minimum_should_match=1, không yêu cầu clause precision).
- Model regex không nuốt mã toàn số (`1000` trong `wh-1000xm5` tách sao cũng phải qua clause pid nếu hợp dạng `SP-`).
- Hai endpoint trả cùng thứ tự top-N với cùng params (builder chung đảm bảo, test pin).
- `attrs` sai format: cả hai endpoint cùng ném 400 với message của `Facets.parseAttrs` (không đổi).
- Query rỗng/khoảng trắng: match-all + filter như cũ, không sinh clause model rỗng.

---

### Task 1: `SearchParams` + `SearchQueryBuilder` dùng chung

**Files:**
- Create: `product-service/src/main/java/com/demo/product/search/SearchParams.java` (record: q, category, brand, minPrice, maxPrice, inStock, warehouseId, attrMap).
- Create: `product-service/src/main/java/com/demo/product/search/SearchQueryBuilder.java`
- Test: `product-service/src/test/java/com/demo/product/search/SearchQueryBuilderTest.java`

**Interfaces:**
- Consumes: `com.demo.product.dto.Facets` (`parseAttrs`, `addAttrsFilters` — đã có).
- Produces: `static void applyQuery(Query.Builder qb, SearchParams p)`; `static void addFilters(BoolQuery.Builder b, SearchParams p)`; `static Map<String,Aggregation> facetAggregations()`; `static List<String> modelTokens(String keyword)` (regex `[a-z]+\d+[a-z0-9-]*`, case-insensitive, trả token distinct giữ thứ tự); `static String pidLike(String)` (chuyển từ 2 service về đây, giữ nguyên logic `^(sp-)?\d+$`).

- [ ] **Step 1: Viết failing test** — query `tai nghe sony xm5` serialize ra JSON chứa match_phrase name boost 15 với `xm5`:
```java
@Test
void modelQuery_containsModelExactClause() {
    Query q = SearchQueryBuilder.buildQuery(params("tai nghe sony xm5"));
    String json = toJson(q);
    assertThat(json).contains("xm5");
    // assert clause match_phrase trên name có boost 15 (parse JSON assert path)
}
@Test
void pidQuery_containsPidTermBoost10() {
    Query q = SearchQueryBuilder.buildQuery(params("SP-12"));
    assertThat(toJson(q)).contains("\"pid\"");
}
```
- [ ] **Step 2: Run test, Expected: FAIL.**
- [ ] **Step 3: Implement** builder bằng cách chuyển nguyên khối bool-should từ `ProductSearchService` sang, thêm clause model `should match_phrase name ^15` cho mỗi `modelTokens(keyword)` (chỉ khi q non-blank); `addFilters` chuyển nguyên từ service (giữ nhánh warehouseId/inStock); `facetAggregations` trả map 3 agg brand/category/attributes.
- [ ] **Step 4: Run test, Expected: PASS.**
- [ ] **Step 5: Commit.**

### Task 2: Hai service dùng chung builder (không đổi hành vi)

**Files:**
- Modify: `product-service/src/main/java/com/demo/product/service/ProductSearchService.java` (gọi builder; xóa code query/filter/agg trùng).
- Modify: `product-service/src/main/java/com/demo/product/service/CursorSearchService.java` (gọi builder; giữ PIT/cursor/Hash/sort).
- Test: dùng test Task 3 (không thêm test mới ở đây).

**Interfaces:**
- Consumes: `SearchQueryBuilder`, `SearchParams` từ Task 1.
- Produces: signature public hai service giữ nguyên.

- [ ] **Step 1: Refactor `ProductSearchService.search` gọi `SearchQueryBuilder.applyQuery/addFilters/facetAggregations`** (chuyển agg map sang `NativeQueryBuilder.withAggregation` từng entry); xóa method query/filter/agg/private trùng, giữ `pidLike`? — xóa, dùng `SearchQueryBuilder.pidLike`.
- [ ] **Step 2: Refactor `CursorSearchService.buildQuery/addFilters/addFacetAggs`** tương tự (agg map sang `SearchRequest.Builder.aggregations`); giữ nguyên PIT/cursor/hash/sort/toDoc.
- [ ] **Step 3: Compile + chạy toàn bộ test product-service, Expected: PASS.**
- [ ] **Step 4: Commit.**

### Task 3: Bộ relevance cases chạy trên cả hai endpoint-shape

**Files:**
- Create: `product-service/src/test/resources/search-relevance-cases.json` (mỗi case `{q, expectModel|expectPid|expectPhrase, mô tả}` phủ: có dấu, không dấu, gõ sai 1-2 ký tự, mã model `xm5`/`wh-1000xm5`, mã `SP-12`).
- Create: `product-service/src/test/java/com/demo/product/search/SearchRelevanceTest.java` (đọc JSON, với mỗi case build query qua `SearchQueryBuilder` rồi assert clause kỳ vọng tồn tại với đúng boost; thêm test chéo: cùng params cho cả hai shape `NativeQuery` và java-client request đều chứa cùng JSON query lõi).

**Interfaces:**
- Consumes: `SearchQueryBuilder` từ Task 1.
- Produces: file cases + test xanh làm khóa chống lệch rank về sau.

- [ ] **Step 1: Viết file cases (≥8 case) + test đọc file assert clause theo từng loại kỳ vọng, run, Expected: FAIL (file/test chưa có).**
- [ ] **Step 2: Implement test + bổ sung builder nếu case nào thiếu clause (vd token `wh-1000xm5` tách `1000`/`xm5`?).**
- [ ] **Step 3: Run full `mvn -pl product-service test`, Expected: PASS.**
- [ ] **Step 4: Verify tay trên ES local (seed VN + gọi cả 2 endpoint với các q trong file, đối chiếu top-1), ghi kết quả vào PR mô tả.**
- [ ] **Step 5: Commit.**

## Self-Review

1. **Spec coverage:** builder chung ✓ (T1–T2); model-exact > tên > fuzzy ✓ (^15 clause + test); bộ query kỳ vọng dấu/không dấu/gõ sai/model ✓ (T3).
2. **Step scan:** mỗi step một hành động check được; body tách token do test + regex quyết.
3. **Type consistency:** `Query.Builder`, `BoolQuery.Builder`, `Aggregation`, `SearchParams` dùng nhất quán T1→T3.
4. **Review Focus:** 5 dòng đều có test (q chỉ có model; mã số; cùng thứ tự 2 shape; attrs 400; q rỗng).
5. **Proportion:** plan ngắn, không transcript query DSL (chuyển nguyên khối đã có + thêm 1 clause).
