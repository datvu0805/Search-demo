# Search Quality + Sync Upgrade — Design (Option B)

## Intent & why
Verification 03-12-2026 showed: vi_tokenizer CocCoc + asciifolding + fuzziness + suggest bool_prefix + retry/DLQ/replay already exist. Real gaps: (1) scoring has no exact-phrase / pid / brand signal, (2) synonym infra exists but empty by default + requires delete-index to change, (3) no size/color attributes + no facet aggs, (4) inventory branch version guard uses `Instant.now()` so stale events overwrite fresh stock, (5) no consumer-lag metric. Goal: close these 5 without breaking running index; read/write go through alias `products-read`.

## Goals
- Query `áo thun nam` ranks exact-phrase name first; query `123` / `SP-123` hits pid exact; query brand name boosts same-brand docs.
- Default synonym rules (laptop~máy tính xách tay, dtdd~điện thoại~smartphone, ...) work out of the box; changing rules does NOT require delete-index restart (search-time).
- API returns facets for `brand`, `category`, plus new `attributes` (size/color) with filter support.
- Inventory events ordered correctly via Debezium event time; replay/out-of-order safe.
- `sync-status` exposes real consumer lag + per-doc mismatch including stock.

## Non-goals / anti-goals
- Non-goal: full completion-suggester index, autocomplete ranking, typo dictionary beyond fuzziness.
- Non-goal: zero-downtime synonym for index-time path (we abandon index-time synonyms).
- Anti-goal: breaking existing mapping for running index without alias migration. Failure = search returns wrong stock after upgrade.

## Constraints
- ES 8.7.0 + analysis-vietnamese plugin (vi_tokenizer) pinned; Spring Data ES.
- Debezium JSON envelope `{payload: {op, after, before, ts_ms, source...}}`; Kafka topics `dbserver1.public.products`, `dbserver2.public.inventory`.
- Reads via alias `products-read`; writes currently to `products` index (`ProductIndexService.PRODUCTS`). PIT cursor reads alias.
- Sort tie-break `pid` (never `_id`).

## Approaches considered
- **A. Minimal patch, no mapping change:** phrase/pid/brand boost at query only; default rules into `SEARCH_SYNONYMS_LINES` (one reindex); terms agg on brand/category only; guard via ts_ms; lag via endOffset-committed. Rejected: synonym still needs reindex per change; no size/color facet.
- **B. Full search pack (CHOSEN):** search-time synonym + nested attributes + facet aggs + alias migration + ts_ms guard + lag metric. More test/migration work, but solves demo-visible quality.
- **C. Sync-first:** guard + lag only, search gets light scoring patch. Rejected: leaves search experience flat, which is the demo goal.

## Design (chosen B)

### 1. Scoring (query-side, both ProductSearchService + CursorSearchService same shape)
- Keep existing multi_match best_fields (name^3, searchText, nameNoaccent^2, name.standard, description...) with fuzziness AUTO + AND.
- Add `should` clause (affects score only, filter unchanged):
  - `match_phrase` on `name` ^6 and `searchText` ^3 for exact-phrase signal.
  - `term` exact on `pid` ^10 when q matches `^(sp-)?\d+$` case-insensitive after trim (normalize: strip, uppercase `SP-` prefix, compare against pid as stored string). Non-matching queries skip this clause.
  - `match` on `brand` ^2 (brand stays keyword filter; scoring uses a new `brand_text` sub-field OR query-time match on keyword — builder picks; recommended: add `brand_text` text field with vi_standard_fold at mapping v2, backfill on reindex).
- No change to filter semantics.

### 2. Synonyms: index-time -> search-time
- Stop injecting `vi_synonym` filter into `vi_fold` at index time. Instead define `vi_search` analyzer (search_analyzer only) = vi_tokenizer + lowercase + asciifolding + synonym_graph (search-time), backed by file/env rule list with defaults committed in repo (`es/synonyms-default.txt`), overridable by `SEARCH_SYNONYMS_LINES`.
- `name/description/searchText` keep index analyzer `vi_fold`; set `search_analyzer: vi_search`. Changing rules = update file/env + reload search analyzer (no reindex).
- Ship default VI e-commerce rules in `es/synonyms-default.txt` (DECIDED): `laptop, máy tính xách tay, notebook` | `điện thoại, dtdd, smartphone, mobile` | `tai nghe, headphone, earphone` | `giày, giay, sneaker, giày thể thao` | `áo thun, ao thun, t-shirt, tee` | `tivi, tv, television` | `tủ lạnh, tu lanh, refrigerator` | `máy giặt, may giat, washing machine`. Env `SEARCH_SYNONYMS_LINES` overrides file when set.

### 3. Attributes + facets
- Mapping v2 adds `attributes`: nested `{name: keyword, value: keyword}` (e.g. size=M, color=đỏ) + `brand_text` (text, vi_standard_fold) for scoring.
- Product write path (DECIDED — max scope): catalog-service owns attribute definitions; product-service gains nullable `attributes` JSON column (map name->value, e.g. `{"size":"M","color":"đỏ"}`) exposed in create/update API; indexer reads it from the CDC `after` image and indexes as nested. Reindex backfills existing docs with empty attributes. If catalog-service is unreachable at index time, index with empty attributes + warn log (degraded, never blocks sync).
- API: `GET /search` and `/search/cursor` accept `attrs` param format `size:M,color:do` (comma-separated `name:value`, AND semantics across pairs — must match ALL pairs; value matching is exact keyword, accent-sensitive as stored). Response adds `facets: {brand[], category[], attributes{size[], color[]}}` via terms aggs (size cap 20 each).
- `brand_text` (text, vi_standard_fold) ADDED in mapping v2; brand scoring uses `match` on `brand_text` ^2. Backfilled on reindex from `brand` keyword value.
- ProductDoc + ProductDocument both gain the new fields.

### 4. Index migration (zero-downtime)
- `IndexInitializer`: create `products-v2` with settings+mapping v2 when alias points at v1; reindex via ES `_reindex` API (idempotent, rerunnable); switch `products-read` alias to v2; keep v1 until verified. Never delete v1 in code.
- Writes during migration: single-write to `products` (old index) + CDC replay catches up v2 after switch — acceptable eventual-consistency window for demo; documented, no dual-write.

### 5. Inventory version guard fix
- `applyInventoryEvent` stops using `Instant.now()` as `stockVersion`. Use Debezium `payload.ts_ms` (fallback: `source.ts_ms`, fallback: row `updatedAt` epoch-milli) as event version; skip when `eventVersion <= existing.stockVersion`. `updatedAt` of doc = event time, not now (millis precision).
- Product branch keeps existing guard (updatedAt + productVersion); no change except sharing the same `instantOf/tsMs` helper.

### 6. Lag observability (just enough)
- Extend existing `sync-status` (DECIDED, no new endpoint): add per-topic lag (`endOffset - committed` for `search-indexer` group on both CDC topics) + `pgCount/esCount/lag` + `reconcile(sample)` extended to compare `stock` too.
- Alert log when DLQ pending > 100 (already exists) stays.

## Left to builder
- Exact boost numbers above are final; only relevance-test ordering asserts behavior.
- Tests: relevance cases (phrase first, pid exact first, brand boost, unaccented query, synonym query), facet buckets, stale-inventory-event test using ts_ms, lag field smoke.

## Verification
- Seed VN products; assert query ordering; assert synonym query recall; assert facet response shape; kill/restart consumer to create lag and check lag endpoint moves; replay old inventory event and assert stock unchanged.
