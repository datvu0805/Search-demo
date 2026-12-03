# Design: Retry + DLQ + Replay + Quan sát lỗi CDC (Cách A — gọn trong app)

Ngày: 2026-12-03 | Trạng thái: đã duyệt + đã thi công và verify end-to-end (poison→DLQ, ES-down→retry→DLQ→replay→doc lên)

## 1. Intent & Why

- Consumer hiện tại nuốt mọi lỗi (`catch + log`) → ES sập lúc CDC chạy là mất event âm thầm, không retry, không dấu vết, không replay.
- Mục đích: lỗi tạm thời tự khỏi (retry giới hạn + backoff), lỗi dai dẳng vào DLQ kèm nguyên nhân, replay được, nhìn được số liệu ngay trên FE demo.

## 2. Goals / Non-goals / Anti-goals

**Goals:**
- Retry giới hạn + backoff mũ cho lỗi tạm thời ES (timeout, mất kết nối, HTTP 429/502/503/504): tối đa 3 lần (2s → 4s → 8s), hết thì vào DLQ.
- Lỗi cứng (JSON Debezium sai, mapping sai, dữ liệu sai kiểu) → DLQ ngay, không retry vô ích.
- 1 topic DLQ `search.products.dlq` (đúng spec gốc đã hứa); mỗi bản ghi DLQ giữ nguyên payload + header: topic gốc, partition/offset gốc, loại exception, message, stacktrace, thời điểm.
- Replay: `POST /api/dlq/replay?max=N` đọc DLQ → bắn lại đúng topic gốc (giữ key) → xóa/xử lý xong thì commit; `GET /api/dlq/stats` trả `{retryAttempts, dlqReceived, dlqPending, replayed}`.
- Quan sát: Micrometer counters + `/actuator/prometheus` + log WARN khi DLQ tồn đọng vượt ngưỡng (100); FE tab Quản trị hiện số liệu + nút replay; sync-status kèm `dlqPending`.
- Không mất event đã commit: dùng container error handler (không nuốt exception trong listener).

**Non-goals:**
- Không Grafana/Prometheus container (để riêng đợt sau nếu cần).
- Không auto-replay định kỳ (replay là thao tác tay có kiểm soát, tránh vòng lặp độc).
- Không mã hóa/signature DLQ.

**Anti-goals:**
- Retry vô hạn hoặc nuốt lỗi im lặng — cấm.
- Replay làm mất thứ tự key hoặc nhân đôi xử lý ngoài ý muốn (replay giữ nguyên key → cùng partition → thứ tự theo key được bảo toàn).

## 3. Constraints

- Giữ 1 lệnh deploy, không thêm container.
- Tương thích offset đã commit hiện tại (đổi error handler không rewind consumer).
- Topic DLQ tự tạo khi publish lần đầu (Kafka đã bật auto-create).

## 4. Approaches (đã cân nhắc, bạn chốt Cách A)

- **A — Spring-Kafka chuẩn trong app (ĐÃ CHỌN):** DefaultErrorHandler + DeadLetterPublishingRecoverer + endpoint replay/stats + FE.
- B — A + Prometheus/Grafana container (loại: nặng máy demo).
- Tự retry tay trong consumer (loại: dễ sai offset/commit, code nhiều).

## 5. Thiết kế chi tiết (để cho Builder)

**search-indexer:**
- Pom: thêm `spring-boot-starter-web`, `spring-boot-starter-actuator`, `micrometer-registry-prometheus`.
- `KafkaErrorConfig` (mới):
  - `DeadLetterPublishingRecoverer` với destination resolver cố định → `search.products.dlq` (giữ partition gốc).
  - `DefaultErrorHandler(recoverer, new ExponentialBackOff(2000, 2.0))` + `setMaxFailures` ~4 (1 lần đầu + 3 retry); `addRetryableExceptions(...)` cho `ConnectException`, `SocketTimeoutException`, ES `ElasticsearchException` 429/502/503/504 (phân loại theo status trong `ElasticsearchException.status()`); `addNotRetryableExceptions(...)` cho `JsonProcessingException`, `IllegalArgumentException` (payload sai).
  - BackOff dùng `ExponentialBackOffWithMaxRetries` (Boot 3.2: `ExponentialBackOffIntervalFunction`?) — chốt lúc code theo API spring-kafka hiện có, test compile làm chuẩn.
- `CdcConsumer` (sửa): bỏ try/catch bao toàn thân; giữ try/catch hẹp chỉ quanh `es.get`/`es.update`/`es.delete` cho case lành tính (doc chưa có → return, không ném); mọi lỗi ES thật (kết nối, 5xx) và lỗi parse JSON thì ném ra ngoài.
- Phân loại lỗi ES: helper `isTransientEsError(e)` — `instanceof` + unwrap `cause` (SDE bọc `ElasticsearchException`/`DataAccessResourceFailureException`).
- Replay: `DlqService` dùng `KafkaTemplate<String,String>` (cấu hình producer String) + consumer thủ công (`KafkaConsumer` với `group.id=search-indexer-replay`, `enable.auto.commit=false`, poll `search.products.dlq`, đọc header `dlq-original-topic`/`kafka_offset`...) gửi lại qua template (giữ key = productId/inventory key nếu có, không thì round-robin), commit từng batch; endpoint `DlqController`: `POST /api/dlq/replay?max=100`, `GET /api/dlq/stats`.
- Stats: `DlqStats` đếm bằng Micrometer `Counter` (replay ghi nhận) + `dlqPending` = endOffset − committedOffset của group `search-indexer-replay`? Đơn giản hơn: consumer group riêng `dlq-monitor` chỉ lấy metadata (không commit) để tính lag. Chốt: stats = counters (retry, dlq-received via listener đếm? — recoverer không hook counter dễ; đếm dlq-received bằng interceptor? Đơn giản: đếm trong recoverer custom wrapper tăng counter trước khi publish). Ghi rõ trong code.
- `application.yml` indexer: `server.port: 8084` (tránh đụng), actuator expose `health,prometheus,metrics`, management port cùng 8084.
- `docker-compose.yml`: `search-indexer` thêm `ports: 8084`; nginx thêm `location /api/dlq` → `search-indexer:8084`; vite proxy thêm `/api/dlq → localhost:8084`.

**Frontend (tab Quản trị, card mới "DLQ & Replay"):**
- Hiện `retryAttempts / dlqReceived / dlqPending / replayed`, nút "Replay tối đa 100" + confirm, refresh số sau replay. Cảnh báo đỏ khi `dlqPending > 100`.

**Verify (Builder chạy hết):**
- Unit/integration: test phân loại lỗi (transient vs cứng), test recoverer ghi đúng DLQ + header, test replay giữ key.
- E2E trên stack thật: dừng ES 1 phút → tạo SP → ES lên → doc tự xuất hiện (retry); phá mapping 1 event (gửi tay payload sai vào topic) → vào DLQ → stats tăng → replay → xử lý xong.
- `docker compose up --build` vẫn 1 lệnh, FE hiện số liệu.

## 6. Builder check (tự đọc vai builder)

- Hỏi: counter `dlq-received` đếm ở đâu khi recoverer là của framework? → Đáp: bọc recoverer trong lambda custom tăng counter rồi delegate (ghi trong doc, builder làm theo).
- Hỏi: replay có xóa message khỏi DLQ không? → Đáp: không xóa (Kafka immutable); replay = đọc lại + bắn lại topic gốc; idempotent của consumer (upsert theo id + updatedAt guard) khiến replay an toàn. Ghi rõ trong README để phỏng vấn không bị hỏi khó.
- Không còn câu hỏi chặn nào khác.
