# Search Hardening (4 items) — Design

## Intent & why
Đóng 4 lỗ hổng đã xác nhận trong code hiện tại: (1) ghi đè mất update giữa 2 nguồn CDC,
(2) replay DLQ commit sai offset, (3) 2 endpoint search lệch nhau + thiếu thứ hạng model chính xác,
(4) chưa có quy trình dựng lại index khi đổi analyzer. Mục tiêu: sync đúng + search ổn định +
vận hành được khi đổi mapping.

## Goals
- 1. ProductIndexService: đổi giá + đổi tồn cùng lúc → giữ cả hai; replay event cũ không ghi đè mới.
- 2. Replay DLQ: poll 20, replay 5 → lần sau còn 15; phân biệt được ES lỗi vs gửi DLQ thất bại.
- 3. Hai endpoint search dùng chung 1 builder; query `tai nghe sony xm5` ưu tiên: exact model > tên > fuzzy;
  có bộ test query kỳ vọng (dấu / không dấu / gõ sai / mã model).
- 4. Có quy trình tạo index version mới → nạp → bắt kịp CDC → chuyển alias; có lag + lỗi index + DLQ metrics;
  đối soát mẫu phát hiện sai giá/tồn kể cả khi count bằng nhau.

## Non-goals / anti-goals
- Non-goal: dual-write đồng thời 2 index trong thời gian dài; đổi tokenizer không cần reindex (bất khả thi).
- Non-goal: full autocomplete-suggester, ML ranking.
- Anti-goal: migration xóa index cũ trong code; replay poison-pill mù quáng. Thất bại = mất update thầm lặng
  hoặc mất offset DLQ.

## Constraints
- ES 8.7.0 + analysis-vietnamese (vi_tokenizer); Spring Data ES + native Java client song song.
- Debezium envelope `{payload:{op, after, before, ts_ms, source}}`; topics `dbserver1.public.products`,
  `dbserver2.public.inventory`; key = productId (đúng thứ tự theo key trong partition).
- Đọc qua alias `products-read`; ghi indexer hiện hardcode `products-v2` (sẽ đổi sang write-alias).
- Sort tie-break `pid`, không sort `_id`.

## Approaches considered
- **1. Atomic update:** (a) scripted partial update + version-guard trong script (CHỌN); (b) optimistic locking
  if_seq_no/if_primary_term — loại vì Spring Data ES che seq_no, retry phức tạp; (c) tách 2 index product/stock —
  loại vì vỡ query/facet hiện tại.
- **2. Replay:** (a) commit offset từng partition theo bản ghi gửi thành công (CHỌN); (b) giữ commit cuối batch —
  loại vì mất offset như đã phân tích; (c) replay qua KafkaTemplate transaction — loại vì overkill.
- **3. Search:** (a) tách `SearchQueryBuilder` dùng chung + clause model-exact (CHỌN); (b) viết lại relevance bằng
  rank_feature/script — loại vì khó duy trì; (c) giữ 2 bản copy đồng bộ tay — loại vì chính là nguồn lệch.
- **4. Reindex:** (a) versioned index + alias + nguồn nạp chọn được ES-to-ES hoặc DB-to-ES, cắt khi lag < ngưỡng
  (CHỌN — đã chốt ở vòng trước là A + nửa B); (b) xóa-tạo lại tại chỗ — loại vì downtime + mất dữ liệu;
  (c) dual-write dài hạn — loại vì gấp 2-3 lần độ phức tạp.

## Design

### 1. ProductIndexService — scripted update theo nhóm trường
- Tách 2 nhóm: product-fields (name, description, searchText, nameNoaccent, brand, brand_text, attributes,
  price, category, productVersion, updatedAt) vs stock-fields (stock, stockByWarehouse, stockVersion, updatedAt).
- Dùng ES Update API + painless script + `upsert` doc đầy đủ cho lần đầu:
  - script product: `if (params.pv > (ctx._source.productVersion ?: -1)) { cập nhật nhóm product; ctx._source.productVersion = params.pv; ctx._source.updatedAt = params.t }`
  - script stock: tương tự với `stockVersion`, gộp entries theo warehouseId, `stock = sum(qty)`.
- `retry_on_conflict=3`. Delete giữ nguyên (delete by id). Version lấy từ `ts_ms` chung đã có.
- Test: gửi product-event + inventory-event cùng lúc từ 2 thread → assert giữ cả hai; replay event cũ → không đổi.

### 2. KafkaErrorConfig + DlqService — replay commit đúng
- `DlqService.replay(max)`: poll từng batch; với mỗi record đọc header topic gốc, `template.send(...).get()`;
  record nào gửi OK thì ghi `offset+1` vào map per-partition; record fail thì dừng partition đó, không commit nó.
  Commit bằng `commitSync(map)` (offsets đã gửi thành công), không commit cuối batch mù.
  Nhờ đó poll 20 replay 5 → 15 còn lại vẫn pending.
- Phân biệt lỗi: ES lỗi (retryable) đi DefaultErrorHandler 3 lần backoff 2s/4s/8s rồi DLQ + counter
  `cdc.retry.attempts`; JSON/validation lỗi vào DLQ ngay; DLQ publish fail → counter `cdc.dlq.publish_failed` +
  log error + KHÔNG commit (giữ lại để thử lại), tách khỏi `cdc.dlq.received`.
- Poison-pill: replay vẫn vào DLQ lại → ghi chú trong response + không auto-replay vòng lặp; chỉ replay khi đã sửa payload.

### 3. Search thống nhất + thứ hạng model
- Tách `SearchQueryBuilder` (product-service, dùng chung cho `ProductSearchService` + `CursorSearchService`):
  một hàm build bool-should + minimum_should_match=1 và một hàm build filter + một hàm build aggs.
  Hai service chỉ khác cách chạy (from/size vs PIT/search_after) và map kết quả.
- Thứ hạng với `tai nghe sony xm5` (và mọi query có mã model): tách token model bằng regex `[a-z]+\d+[a-z0-9-]*`
  (vd `xm5`, `wh-1000xm5`): clause `match_phrase` exact model trên `name` boost cao nhất (^15, query-time,
  không đổi mapping vì lần này ở yên v2; khi bump version sau sẽ thêm sub-field keyword cho name để dùng
  `term` exact), rồi mới đến phrase tên (^6/^3), pid exact (^10), brand_text (^2), multi_match precision
  (AND+fuzz), synonym recall (OR). Model-exact chỉ cộng điểm, không lọc.
- Bộ test kỳ vọng `search-relevance-cases.json`: mỗi case `{q, expectFirstPid | expectContains, mô tả}` phủ
  có dấu / không dấu / gõ sai 1-2 ký tự / mã model / `SP-`id. Cả 2 endpoint chạy cùng bộ case.

### 4. IndexInitializer + vận hành — quy trình versioned
- Quy ước `products-vN`, version mục tiêu từ env `ES_INDEX_VERSION` (lần này giữ `2`, không bump).
  Ghi indexer chuyển sang write-alias `products-write` (trỏ cùng index với read trong trạng thái ổn định).
- Luồng dựng lại (kiểu dự án lớn, gRPC streaming là đường chính): tạo `products-v{N}` từ settings/mapping resources
  → job backfill đọc Postgres qua **gRPC streaming**: `StreamProducts` (product-service làm server, đẩy full product
  + attributes theo batch trên 1 stream) và bulk stock (inventory-service, trả tồn nhiều sản phẩm/lần thay vì gọi
  từng id) → ghi thẳng vN → chờ CDC bắt kịp: lag 2 topic < ngưỡng (vd 100) trong K vòng liên tiếp → verify count +
  sample reconcile → switch atomically `products-read` + `products-write` sang vN → giữ vN-1, không xóa trong code.
  REST phân trang (product/inventory API hiện có) giữ làm fallback khi gRPC chưa sẵn; ES `_reindex` từ alias hiện tại
  (`op_type=create` + backfill script) là fallback cuối khi cần nhanh.
- Quan trắc: giữ `lag()` + `stats()` hiện có; thêm metric lỗi index (`es.index.failures`) và DLQ pending vào
  sync-status; alert khi DLQ > 100 (đã có) + khi lag > ngưỡng 5 phút.
- Đối soát mẫu: `reconcile(sample=N)` đọc N id ngẫu nhiên từ Postgres, so từng doc ES theo `price`, `stock`,
  `stockByWarehouse` tổng, `brand`, `updatedAt`; báo mismatch chi tiết từng field (bắt được sai giá/tồn khi
  count bằng nhau). Không full-scan mặc định.

## Left to builder
- Số boost model-exact (^15) là final; ngưỡng lag 100 + K=3 vòng là default, cho phép env override.
- Regex model là heuristic; case lạ (model toàn số) rơi về clause pid đã có.
- `ES_INDEX_VERSION` bump bằng tay mỗi lần đổi analyzer index-time; đổi synonym search-time không cần bump.

## Verification
- Item 1: test đồng thời giá+tồn + replay cũ như trên.
- Item 2: test replay 20/5 còn 15; test DLQ publish fail không mất offset; test ES 500 retry đủ 3 lần.
- Item 3: chạy `search-relevance-cases.json` trên cả 2 endpoint, tất cả pass.
- Item 4: write-alias `products-write` trỏ đúng v2 + job backfill DB-to-ES chạy dry-run thành công trên môi trường
  dev (ghi ra index thử, không cắt alias); reconcile mẫu phát hiện được doc sửa giá tay lệch.
