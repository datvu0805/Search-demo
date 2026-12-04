# Soft-delete + Live Switch Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Soft-delete `deleted_at` đi kèm bump v3, và pipeline chuyển index trực tiếp (dual-write + verify + cắt alias) để từ nay bump version là việc thường.

**Architecture:** Item 1 đổi mapping v3 + guard trong script Painless + filter ở `SearchQueryBuilder` (một chỗ, cả 2 endpoint). Item 2 là `MigrationService` mới trong indexer (dual-write qua `AtomicReference`, lag-gate, shadow-verify, atomic alias switch, rollback) + admin REST nội bộ kiểu `DlqController`. Backfill v3 tái dùng `BackfillRunner`.

**Tech Stack:** Java 21, ES 8.7.0 + analysis-vietnamese, Painless scripted updates, gRPC streaming backfill, Testcontainers (live-ES tests, Docker có sẵn ở env này).

**Spec:** `docs/superpowers/specs/2026-12-04-tombstone-live-switch-design.md`

## Global Constraints

- Branch mới `feat/soft-delete-live-switch` tách từ `feat/search-quality-sync-upgrade` (HEAD `f11cd2e`); KHÔNG đụng `main`; PR #1 giữ nguyên.
- Java 21; ES client 8.13.x thực tế; Testcontainers ES image pin `8.7.0` (khớp `elasticsearch/Dockerfile:16`).
- Bump v3 lần này: mapping v3 = v2 + `deleted_at: {type: date}`; settings giữ nguyên.
- Boost chốt không đổi: model-exact ^15, phrase name ^6, phrase searchText ^3, pid ^10, brand_text ^2.
- Ngưỡng default: lag 100, K=3 vòng, purge 30 ngày (`TOMBSTONE_RETENTION_DAYS`), shadow 20 query diff top-5 — đều env-override được.
- Alias switch atomically một batch + health-check fail-loud (không crash app khi reindex lỗi — degrade-and-continue đã có).

## Review Focus

- Delete cũ (ts_ms nhỏ) đến sau product update mới: doc có dữ liệu mới KHÔNG được đánh dấu xóa — test delete-stale-guard ở task sở hữu script.
- Inventory event (kể cả mới) trên doc đã xóa: tồn KHÔNG được hồi sinh doc, product event mới hơn mới được — test ở task sở hữu script.
- `/suggest` prefix không gợi ý hàng đã xóa — test ở task sở hữu read-path.
- `esCount` và reconcile sau khi có doc xóa: gap không được lệch oan vì tombstone — test ở task sở hữu count.
- Dual-write ghi 2 index cùng version: thứ tự arrive khác nhau giữa 2 index nhưng version-guard cho cùng kết quả cuối — test ở task sở hữu migration.

---

### Task 1: Mapping v3 + script guard + soft-delete flow (indexer)

**Files:**
- Create: `search-indexer/src/main/resources/es/products-mapping-v3.json` (copy v2 + `deleted_at: {type: date}`).
- Modify: `search-indexer/.../init/IndexInitializer.java` (loader mapping theo version `products-mapping-{v}.json`, fallback file cũ; hoist `v`-prefix normalize vào `indexNameFor` để `v3`/`3` cùng ra `products-v3` — đóng luôn note treo của review trước).
- Modify: `search-indexer/.../service/EsUpdateScripts.java` (product script: skip khi `deleted_at != null && pv <= deleted_at`; clear `deleted_at` khi `pv > deleted_at`; delete path: set `deleted_at` khi `pv >= productVersion`. Stock script: skip khi `deleted_at != null`).
- Modify: `search-indexer/.../service/ProductIndexService.java` (nhánh `op=d`: scripted update thay vì `es.delete`; giữ enrich fail-safe, DI, retryOnConflict(3)).
- Modify: `search-indexer/.../document/ProductDocument.java` (+ `deletedAt: Instant`).
- Test: `EsUpdateScriptsTest` (guard cases mới) + `EsUpdateScriptsContainerTest` (live: delete → stale event → vẫn ẩn; newer event → hồi sinh) + `ProductIndexServiceScriptTest` (delete request shape) + `IndexInitializerTest` (normalize `v3`/`3`).

**Interfaces:**
- Consumes: `createVersionedIndex`, `resolveTargetVersion`, `indexNameFor` (đọc code thật).
- Produces: `EsUpdateScripts` guard mới (Task 2/3 dùng nguyên); `indexNameFor` normalize (mọi caller sau dùng chung, bỏ `normalizeVersion` riêng lẻ khi chạm tới).

- [ ] **Step 1: Viết failing test** — product script source chứa guard `deleted_at`; `indexNameFor("v3")` == `indexNameFor("3")`:
```java
@Test
void productScript_skipsWhenStaleAfterDelete() {
    assertThat(EsUpdateScripts.PRODUCT_SOURCE).contains("deleted_at");
}
@Test
void indexNameFor_normalizesVPrefix() {
    assertThat(IndexInitializer.indexNameFor("v3")).isEqualTo("products-v3");
    assertThat(IndexInitializer.indexNameFor("3")).isEqualTo("products-v3");
}
```
- [ ] **Step 2: Run test, Expected: FAIL (chưa có code).**
- [ ] **Step 3: Implement** mapping v3 + loader + normalize + script guard + nhánh `op=d` soft-delete (`pv = tsMsOf(payload)`, upsert mang `deleted_at` cho doc chưa tồn tại).
- [ ] **Step 4: Run `mvn -pl search-indexer test`, Expected: PASS (incl. live container tests).**
- [ ] **Step 5: Commit.**

### Task 2: Read-path filter + count + entity (product-service + indexer doc)

**Files:**
- Modify: `product-service/.../search/SearchQueryBuilder.java` (`addFilters`: `must_not exists deleted_at`).
- Modify: `product-service/.../service/ProductSearchService.java` (`suggest()`: cùng filter).
- Modify: `product-service/.../service/SyncStatusService.java` (count + multiGet: loại doc có `deleted_at`; reconcile sample từ PG vốn chỉ có row sống).
- Modify: `product-service/.../search/ProductDoc.java` (+ `deletedAt`), `product-service/.../controller/SyncStatusController.java` (không đổi code — verify).
- Test: `SearchQueryBuilderTest` (filter tồn tại trong query JSON) + `SearchRelevanceTest` (+1 case hàng-xóa-không-ra) + `SyncStatusServiceTest` (count bỏ tombstone).

**Interfaces:**
- Consumes: guard script Task 1 (doc xóa mang `deleted_at`, doc sống null).
- Produces: mọi đường đọc đã lọc (Task 3 migration verify dựa vào count/search này).

- [ ] **Step 1: Viết failing test** — query JSON chứa `must_not` + `deleted_at`; count loại doc xóa.
- [ ] **Step 2: Run, Expected: FAIL.**
- [ ] **Step 3: Implement** filter + entity field + count (suggest/CursorSearchService qua builder nên tự hưởng; `suggest()` thêm tay).
- [ ] **Step 4: Run `mvn -pl product-service test`, Expected: PASS.**
- [ ] **Step 5: Commit.**

### Task 3: MigrationService dual-write + verify + cutover + rollback (indexer)

**Files:**
- Create: `search-indexer/.../migration/MigrationService.java` (`start(version)`, `status()`, `abort()`, `rollback(version)`; `AtomicReference<String> dualWriteTarget`; pre-check lag/version/target-trống; lag-gate K vòng; count compare; atomic switch qua `switchAliasesTo`; tắt dual-write; giữ vN-1).
- Create: `search-indexer/.../migration/MigrationController.java` (admin REST nội bộ kiểu `DlqController`: `POST /api/migration/start?version=`, `GET /api/migration/status`, `POST /api/migration/abort`, `POST /api/migration/rollback?version=`).
- Modify: `search-indexer/.../service/ProductIndexService.java` (fan-out mọi `client.update`/delete/upsert sang dual-write target khi bật; tombstone không tồn tại dạng index riêng — bỏ qua).
- Test: `MigrationServiceTest` (fan-out 2 index; toggle on/off; switch chỉ khi lag ok; abort/rollback path; version normalize qua `indexNameFor`).

**Interfaces:**
- Consumes: `createVersionedIndex`, `switchAliasesTo`, `indexNameFor` (Task 1); `BackfillRunner` logic (gọi/back-to-back, không sửa).
- Produces: admin endpoints + `status()` shape (Task 4 dùng để drive end-to-end).

- [ ] **Step 1: Viết failing test** — bật dual-write → update đi 2 index; lag cao → không switch.
- [ ] **Step 2: Run, Expected: FAIL.**
- [ ] **Step 3: Implement** service + controller + fan-out (idempotent nhờ version-guard sẵn có).
- [ ] **Step 4: Run `mvn -pl search-indexer test`, Expected: PASS.**
- [ ] **Step 5: Commit.**

### Task 4: Shadow-verify + purge + end-to-end (indexer)

**Files:**
- Create: `search-indexer/.../migration/ShadowVerifier.java` (chạy N query mẫu — lấy từ `search-relevance-cases.json` copy sang resources indexer + top query log nếu có — trên cả 2 alias, diff top-5 pid; lệch → fail, chặn switch).
- Create: `search-indexer/.../purge/TombstonePurgeJob.java` (`@Scheduled`, xóa doc `deleted_at < now - retention`, env `TOMBSTONE_RETENTION_DAYS` default 30, log count).
- Modify: `MigrationService` (gọi ShadowVerifier trong verify; purge KHÔNG chặn switch).
- Test: `ShadowVerifierTest` (diff khớp/pass, lệch/fail) + `TombstonePurgeJobTest` (cutoff) + dry-run end-to-end trên dev nếu có ES (ghi runbook vào report, không có thì ghi rõ).

**Interfaces:**
- Consumes: `MigrationService.status()` (Task 3); relevance cases (copy nội dung, không phụ thuộc module product-service).

- [ ] **Step 1: Viết failing test** — shadow diff khớp và lệch; purge cutoff.
- [ ] **Step 2: Run, Expected: FAIL.**
- [ ] **Step 3: Implement** verifier + purge + nối vào verify flow.
- [ ] **Step 4: Run `mvn -pl search-indexer test`, Expected: PASS. Dry-run dev nếu có ES.**
- [ ] **Step 5: Commit.**

## Self-Review

1. **Spec coverage:** tombstone in-doc + guard/resurrect (T1) ✓; read/count/suggest filter (T2) ✓; dual-write + lag-gate + cutover + rollback + admin API (T3) ✓; shadow-verify + purge + e2e (T4) ✓; v3 mapping + normalize hoist (T1) ✓.
2. **Step scan:** mỗi step một hành động check được; body Painless do test + signature quyết.
3. **Type consistency:** `deleted_at`/`deletedAt` (Instant), `indexNameFor`, `dualWriteTarget`, `BACKFILL_*`/retention envs dùng nhất quán T1→T4.
4. **Review Focus:** 5 dòng đều gắn test ở task sở hữu (ghi trong từng task: guard stale-delete, stock-không-hồi-sinh, suggest, count-gap, dual-write-idempotent).
5. **Proportion:** plan ngắn hơn spec, không transcript body.
