# DLQ Replay Offsets Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Replay DLQ chỉ commit offset của bản ghi đã gửi thành công (từng partition), phân biệt được ES lỗi vs gửi-DLQ thất bại, poison-pill không mất offset.

**Architecture:** Tách lõi replay thành `replayFrom(Consumer, Sender, max)` thuần (test bằng `MockConsumer` có sẵn trong kafka-clients, không cần broker); commit `commitSync(Map<TopicPartition, OffsetAndMetadata>)` theo tiền tố thành công liên tục từng partition. `KafkaErrorConfig` bọc recoverer đếm `cdc.dlq.publish_failed`.

**Tech Stack:** Java 21, spring-kafka (`DefaultErrorHandler`, `DeadLetterPublishingRecoverer`), kafka-clients `MockConsumer` cho test, Micrometer.

**Spec:** `docs/superpowers/specs/2026-12-04-search-hardening-design.md` (mục 2)

## Global Constraints

- Java 21.
- DLQ topic `search.products.dlq`; replay group `dlq-replay`; commit thủ công (`enable.auto.commit=false`).
- Replay giữ nguyên key khi bắn về topic gốc (giữ thứ tự theo key); consumer chính idempotent nên replay an toàn.
- Không xóa message DLQ (Kafka immutable); replay đọc lại từ committed offset.

## Review Focus

- Record thiếu header topic gốc: bỏ qua + đếm, KHÔNG commit nó, KHÔNG chặn cả batch.
- `send().get()` ném lỗi giữa batch: partition đó dừng ở bản ghi lỗi, các partition khác vẫn commit phần thành công.
- Hai record cùng partition, record trước fail record sau ok: chỉ commit tiền tố liên tục (không commit qua mặt bản fail).
- DLQ publish fail (broker DLQ sập): counter tăng, ném ra để container retry, offset gốc KHÔNG commit.
- `max` lớn hơn số message pending: trả `moved` đúng số đã gửi, note "Không có message DLQ mới" khi 0.

---

### Task 1: `replayFrom` commit theo partition-thành-công

**Files:**
- Modify: `search-indexer/src/main/java/com/demo/indexer/dlq/DlqService.java` (thêm `Sender` functional interface + `ReplayResult replayFrom(Consumer<String,String>, Sender, int)` package-visible; `replay(max)` hiện tại gọi nó với consumer thật + sender bọc `template.send(...).get()`).
- Test: `search-indexer/src/test/java/com/demo/indexer/dlq/DlqServiceReplayTest.java` (dùng `MockConsumer`, sender giả fail có chủ đích).

**Interfaces:**
- Consumes: không (độc lập).
- Produces: `ReplayResult replayFrom(Consumer<String,String> consumer, Sender sender, int max)`; `interface Sender { void send(String topic, String key, String value) throws Exception; }`. Ngữ nghĩa commit: mỗi partition commit tới offset liên tục thành công cuối cùng; record fail → dừng partition đó.

- [ ] **Step 1: Viết failing test** — poll 20, sender chỉ cho 5 đầu rồi throw, lần sau còn 15:
```java
@Test
void replay_commitsOnlySuccessfulPrefix() {
    // MockConsumer 1 partition, 20 records offset 0..19, sender fail từ record 5
    ReplayResult r = service.replayFrom(consumer, failingSender, 20);
    assertThat(r.moved()).isEqualTo(5);
    assertThat(consumer.committed(partition).offset()).isEqualTo(5L);
}
@Test
void replay_skipsRecordWithoutOriginalTopicHeader() {
    // record thiếu header DLT_ORIGINAL_TOPIC: moved không tăng, committed không qua mặt nó
}
```
- [ ] **Step 2: Run test, Expected: FAIL.**
- [ ] **Step 3: Implement `replayFrom`:** giữ khung assign/seek/poll hiện có; gom record theo partition (giữ thứ tự offset); mỗi partition gửi tuần tự, break ở lỗi đầu, ghi `offset+1` của tiền tố thành công vào map; `commitSync(map)` (map rỗng thì không commit); sender fail ở production (`template.send().get()` throw) → propagate sau khi đã commit phần thành công.
- [ ] **Step 4: Run `mvn -pl search-indexer test -Dtest=DlqServiceReplayTest`, Expected: PASS.**
- [ ] **Step 5: Commit** (`git commit -m "fix(indexer): dlq replay commits only successfully sent offsets per partition"`).

### Task 2: Counter `cdc.dlq.publish_failed` + expose trong stats

**Files:**
- Modify: `search-indexer/src/main/java/com/demo/indexer/error/KafkaErrorConfig.java` (bọc recoverer try/catch: publish fail → `dlqPublishFailed.increment()` + log error + ném lại).
- Modify: `search-indexer/src/main/java/com/demo/indexer/dlq/DlqService.java` (`DlqStats` thêm field `dlqPublishFailed`, `stats()` đọc từ registry).
- Test: `search-indexer/src/test/java/com/demo/indexer/error/KafkaErrorConfigTest.java` (mock `KafkaTemplate` throw trên send, gọi recoverer, assert counter = 1).

**Interfaces:**
- Consumes: `DlqStats` dùng ở `DlqController` (thêm field tương thích cộng, controller không đổi code).
- Produces: counter `cdc.dlq.publish_failed`; `DlqStats(retryAttempts, dlqReceived, dlqPending, replayed, dlqPublishFailed)`.

- [ ] **Step 1: Viết failing test** — recoverer với template hỏng vẫn đếm được:
```java
@Test
void dlqPublishFailure_incrementsCounterAndRethrows() {
    // template.send(...) trả future lỗi; gọi recoverer.accept(record, ex)
    // expect: counter cdc.dlq.publish_failed == 1 và ngoại lệ propagate
}
```
- [ ] **Step 2: Run test, Expected: FAIL.**
- [ ] **Step 3: Implement** bọc `countingRecoverer` + mở rộng `DlqStats`/`stats()`.
- [ ] **Step 4: Run test, Expected: PASS; full `mvn -pl search-indexer test` PASS.**
- [ ] **Step 5: Commit.**

## Self-Review

1. **Spec coverage:** commit offset từng partition theo thành công ✓ (T1 + test 20/5); phân biệt ES lỗi vs DLQ-send fail ✓ (T2, ES lỗi giữ nguyên retry 3 lần hiện có); poison-pill không auto-loop ✓ (break + note, ghi trong `ReplayResult.note` khi skip).
2. **Step scan:** mỗi step một hành động check được; không transcript (body gom partition do test quyết).
3. **Type consistency:** `OffsetAndMetadata`, `commitSync(Map)`, `MockConsumer<String,String>`, `Sender` khớp kafka-clients.
4. **Review Focus:** 5 dòng đều gắn test (thiếu header, fail giữa batch, commit qua mặt, publish fail, max > pending).
5. **Proportion:** plan ngắn hơn spec mục 2, không viết hộ body.
