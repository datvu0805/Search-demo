# Tombstone deletes + live index switch — Design (short)

## Intent & why
Đóng 2 khoản nợ đã ghi trong đợt search-hardening: (1) event cũ đến sau delete làm doc sống lại (đã document-and-accept tạm, giờ làm thật bằng tombstone); (2) chưa có đường cắt alias khi CDC đang chảy (dual-write + verify + switch).

## Goals
- Xóa rồi thì event cũ (cùng/kém version) không dựng lại doc; event mới hơn version xóa (tái tạo thật) được phép hồi sinh.
- Đọc/search, đếm sync-status, reconcile đều không thấy doc đã xóa (không rò tombstone ra user).
- Dựng vN mới trong lúc CDC chạy: backfill → dual-write bắt kịp → verify → cắt alias atomically → rollback được.

## Non-goals / anti-goals
- Non-goal: purge tombstone thời gian thực; TTL purge đơn giản là đủ.
- Non-goal: multi-target (>2 index) dual-write; chỉ old + new.
- Anti-goal: switch khi chưa verify lag/count; mất update trong cửa sổ migration là thất bại.

## Constraints (sửa theo chuẩn dự án lớn — đã duyệt)
- Java 21; ES 8.13.x client.
- Lần này BUMP v3 (mapping thêm `deleted_at: date`, còn lại giữ nguyên v2): dự án lớn coi bump version là việc thường vì đã có pipeline chuyển index an toàn (việc 2) — không né đổi mapping nữa.
- Debezium delete envelope: `op=d`, id trong `before`, version = `ts_ms` (helper `tsMsOf` đã có).
- Write-alias/dual-write tái dùng `IndexCoordinates`; switch dùng `switchAliasesTo` (mở rộng target version).

## Approaches (sửa theo chuẩn dự án lớn — đã duyệt)
- **Xóa:** (a) soft-delete `deleted_at` TRONG doc + filter ở read-path, đi kèm bump v3 qua pipeline việc 2 (CHỌN — đúng cách dự án lớn: mapping change là việc thường, tombstone sống cùng doc nên guard/version nhất quán trong một script); (b) tombstone index riêng — LOẠI (né đổi mapping, guard phân tán 2 nơi, read-path/count phải vá nhiều chỗ); (c) bảng deleted trong Postgres + Debezium — LOẠI (đổi connector, nặng); (d) Redis set — LOẠI (thêm infra).
- **Live switch:** (a) dual-write old+new trong cửa sổ migration, idempotent nhờ version-guard sẵn có + shadow-verify so kết quả 2 alias trước khi cắt (CHỌN — đúng runbook dự án lớn); (b) replay offset consumer-group — LOẠI (phẫu thuật offset nguy hiểm); (c) DB-delta re-push theo updated_at — LOẠI (miss delete, cần index thời gian).

## Design

### 1. Replay-after-delete (soft-delete `deleted_at` trong doc, bump v3)
- Mapping v3 = v2 + `deleted_at: {type: date}` (null = đang bán). `ProductDocument`/`ProductDoc` thêm field `deletedAt` (Instant, nullable).
- Delete flow mới trong `ProductIndexService.applyProductEvent` nhánh `op=d`: KHÔNG `es.delete` nữa — scripted update với `pv = ts_ms`: nếu `pv >= productVersion hiện tại` thì set `deleted_at = pv-millis`, `productVersion = pv`, `updatedAt`. Delete cũ hơn update mới nhất → skip (không xóa nhầm dữ liệu mới).
- Guard hồi sinh trong 2 script (sửa `EsUpdateScripts`): product script — nếu `deleted_at != null && params.pv <= deleted_at` → skip; nếu `pv > deleted_at` → apply fields + clear `deleted_at = null` (tái tạo thật). Stock script — nếu `deleted_at != null` → skip luôn (tồn của hàng đã xóa là vô nghĩa; product hồi sinh sẽ enrich lại qua upsert).
- Read-path: `SearchQueryBuilder.addFilters` thêm `must_not exists deleted_at` (một chỗ, cả 2 endpoint). Count trong `SyncStatusService` (match_all/esCount) + `multiGet` reconcile: thêm cùng filter (doc đã xóa không lọt count, không tính lệch). `suggest()` prefix: filter luôn để khỏi gợi ý hàng đã xóa.
- Backfill v3: mọi row từ DB đều `deleted_at = null`. Lưu ý đã biết: hàng đã bị xóa TRƯỚC v3 không có tombstone (doc vắng mặt ở v2) — stale event cực cũ trong cửa sổ dual-write có thể dựng lại; chấp nhận, window ngắn + log.
- Purge (dọn doc đã xóa lâu): scheduled job indexer, xóa doc có `deleted_at < now - TOMBSTONE_RETENTION_DAYS` (default 30, env override), log count. ID Postgres không tái dùng nên an toàn.
- Test: unit (delete-guard skip/pass/resurrect + purge cutoff + filter có mặt trong query) + live-ES Testcontainers (delete → replay event cũ → vẫn ẩn khỏi search/count; event mới hơn → quay lại).

### 2. Live switch khi CDC chạy (dual-write + verify + cắt)
- `MigrationService` mới trong indexer + admin REST nội bộ (`POST /api/migration/start?version=v3`, `GET /api/migration/status`, `POST /api/migration/abort`, `POST /api/migration/rollback?version=v2`):
  1. Pre-check: version != current, lag 2 topic < 100, target chưa tồn tại (hoặc trống).
  2. Tạo vN (`createVersionedIndex`), bật dual-write (`AtomicReference<String> dualWriteTarget` — mọi `client.update`/delete/upsert trong ProductIndexService fan-out sang cả write-alias và vN; tombstone cũng fan-out? Tombstone index là global, không theo version → không cần).
  3. Chạy backfill vào vN (tái dùng BackfillRunner logic, target vN, real mode).
  4. Verify vòng lặp: lag < 100 trong K=3 lần check liên tiếp + count vN ≈ PG count (tolerance env, default 0) + **shadow-verify**: chạy N query mẫu (lấy từ relevance-cases + top query log, default 20) trên cả 2 alias, diff top-5 pid; lệch → dừng, không cắt.
  5. Cắt alias atomically (read+write → vN, một batch, có health-check fail-loud đã có), tắt dual-write, giữ vN-1.
  6. Rollback: switch alias về version cũ (dual-write bật lại nếu cần) — cùng code path, không xóa gì.
- Dual-write an toàn vì mọi write đều idempotent + version-guard (script Painless + ts_ms).
- Test: unit (fan-out gọi 2 index, toggle on/off, switch chỉ khi lag ok, abort/rollback path); live cutover chỉ chạy tay trên dev (runbook trong report).

## Left to builder
- Tên endpoint/question text giữ nguyên convention demo (`/api/migration/*`, log tiếng Việt không dấu như hiện tại).
- Số lag 100 / K=3 / purge 30d là default, env override được.
- `products-tombstones`: 1 shard, 0 replica, mapping `{id: keyword, deletedVersion: long}`.

## Verification
- Tombstone: Testcontainers — delete → replay event cũ (ts_ms nhỏ) → multiGet không thấy; event mới hơn → doc quay lại đủ field.
- Live switch: dev có CDC chạy — start migration → update giá/tồn giữa chừng → sau switch đọc qua alias thấy đủ thay đổi; abort giữa chừng → alias cũ nguyên vẹn; rollback → về cũ.

## Accepted deviations (final review — cố ý, không sửa)
- Spec dòng `products-tombstones: 1 shard...` đã bị thay bằng ruling soft-delete in-doc — bỏ qua khi đọc spec.
- Shadow query là bản rút gọn (`multi_match` searchText/name/brand_text), không copy y nguyên boost production. Chấp nhận vì diff tự nhất quán 2 phía nên vẫn bắt divergence.
- Verify gate so `targetCount >= sourceCount` (raw ES count, gồm tombstone) thay vì chữ trong spec "count vN ≈ PG count". Tự nhất quán vì dual-write fan-out cả delete; khi tombstone nhiều lên thì cân nhắc tolerance riêng.