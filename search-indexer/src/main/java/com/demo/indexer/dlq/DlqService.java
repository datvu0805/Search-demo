package com.demo.indexer.dlq;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.stereotype.Service;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Replay + thống kê DLQ `search.products.dlq`.
 * <p>
 * - Replay KHÔNG xóa message khỏi DLQ (Kafka immutable): đọc lại rồi bắn
 *   sang đúng topic gốc (giữ nguyên key → giữ thứ tự theo key). Consumer
 *   chính idempotent (upsert theo id + guard updatedAt) nên replay an toàn.
 * - Group `dlq-replay` commit offset sau mỗi batch → replay lần sau chỉ
 *   lấy message mới.
 * <p>
 * LUU Y: replay chi hop cho event vao DLQ vi loi TAM THOI (ES sap luc CDC chay).
 * Poison-pill (payload hong, vd JSON sai) replay se hong lai va vao DLQ tiep —
 * loai nay phai sua payload roi moi replay, khong bam replay mu.
 */
@Service
public class DlqService {

    private static final Logger log = LoggerFactory.getLogger(DlqService.class);
    public static final String DLQ_TOPIC = "search.products.dlq";
    private static final String REPLAY_GROUP = "dlq-replay";
    private static final int DLQ_ALERT_THRESHOLD = 100;

    private final KafkaTemplate<String, String> template;
    private final KafkaProperties kafkaProperties;
    private final Counter replayedCounter;

    public DlqService(KafkaTemplate<String, String> template,
                      KafkaProperties kafkaProperties,
                      MeterRegistry registry) {
        this.template = template;
        this.kafkaProperties = kafkaProperties;
        this.replayedCounter = Counter.builder("cdc.dlq.replayed")
                .description("So event DLQ da replay ve topic goc")
                .register(registry);
    }

    public record DlqStats(long retryAttempts, long dlqReceived, long dlqPending, long replayed) {
    }

    public record ReplayResult(int moved, String note) {
    }

    /** Đọc tối đa max message mới từ DLQ rồi bắn lại topic gốc, giữ nguyên key. */
    public ReplayResult replay(int max) {
        Map<String, Object> props = consumerProps();
        int moved = 0;
        try (Consumer<String, String> consumer = new KafkaConsumer<>(props)) {
            List<TopicPartition> partitions = partitionsOf(consumer, DLQ_TOPIC);
            if (partitions.isEmpty()) {
                return new ReplayResult(0, "DLQ chua ton tai (chua co loi nao)");
            }
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            // Bỏ qua message đã replay ở lần trước (theo offset đã commit của group).
            seekPastCommitted(consumer, partitions);

            long deadline = System.currentTimeMillis() + 20_000;
            while (moved < max && System.currentTimeMillis() < deadline) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(2));
                if (records.isEmpty()) {
                    break;
                }
                for (ConsumerRecord<String, String> rec : records) {
                    if (moved >= max) {
                        break;
                    }
                    String originalTopic = header(rec, KafkaHeaders.DLT_ORIGINAL_TOPIC);
                    if (originalTopic == null) {
                        log.warn("[dlq] bo qua message thieu header topic goc (offset {})", rec.offset());
                        continue;
                    }
                    template.send(new ProducerRecord<>(originalTopic, rec.key(), rec.value())).get();
                    replayedCounter.increment();
                    moved++;
                }
                consumer.commitSync();
            }
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new IllegalStateException("Replay DLQ that bai: " + e.getMessage(), e);
        }
        return new ReplayResult(moved, moved == 0 ? "Khong co message DLQ moi" : "Da ban lai " + moved + " event ve topic goc");
    }

    /** Thống kê cho FE + cảnh báo log khi tồn đọng vượt ngưỡng. */
    public DlqStats stats(MeterRegistry registry) {
        long pending = pendingCount();
        if (pending > DLQ_ALERT_THRESHOLD) {
            log.warn("[dlq] ALERT: DLQ ton dong {} event (nguong {}) — can replay", pending, DLQ_ALERT_THRESHOLD);
        }
        return new DlqStats(
                counterOf(registry, "cdc.retry.attempts"),
                counterOf(registry, "cdc.dlq.received"),
                pending,
                counterOf(registry, "cdc.dlq.replayed"));
    }

    // ===== helpers =====

    /** Lag consumer group search-indexer trên 2 topic CDC + tồn đọng DLQ. */
    public record LagReport(Map<String, Long> consumerLag, long dlqPending) {
    }

    public LagReport lag() {
        Map<String, Long> out = new LinkedHashMap<>();
        for (String topic : List.of("dbserver1.public.products", "dbserver2.public.inventory")) {
            out.put(topic, topicLag("search-indexer", topic));
        }
        return new LagReport(out, pendingCount());
    }

    /**
     * Lag = endOffset - committed của group (AdminClient read-only, không join
     * group nên không gây rebalance indexer đang chạy). Lỗi -> -1 (unknown).
     */
    private long topicLag(String group, String topic) {
        Map<String, Object> adminProps = new HashMap<>(kafkaProperties.buildConsumerProperties());
        adminProps.keySet().removeIf(k -> !k.toString().startsWith("bootstrap."));
        try (var admin = org.apache.kafka.clients.admin.AdminClient.create(adminProps);
             Consumer<String, String> consumer = new KafkaConsumer<>(consumerPropsNoGroup())) {
            List<TopicPartition> partitions = partitionsOf(consumer, topic);
            if (partitions.isEmpty()) {
                return 0;
            }
            Map<TopicPartition, Long> ends = consumer.endOffsets(partitions);
            var committed = admin.listConsumerGroupOffsets(group)
                    // Budget 2.5s: product-service cho /lag 3s, quá là -1 (unknown) cho đỡ treo.
                    .partitionsToOffsetAndMetadata().get(2500, java.util.concurrent.TimeUnit.MILLISECONDS);
            long lag = 0;
            for (TopicPartition tp : partitions) {
                long end = ends.getOrDefault(tp, 0L);
                var meta = committed.get(tp);
                lag += Math.max(0, end - (meta == null ? 0 : meta.offset()));
            }
            return lag;
        } catch (Exception e) {
            log.info("[lag] khong doc duoc lag {}: {}", topic, e.getMessage());
            return -1;
        }
    }

    private Map<String, Object> consumerProps() {
        Map<String, Object> props = new HashMap<>(kafkaProperties.buildConsumerProperties());
        props.put("group.id", REPLAY_GROUP);
        props.put("enable.auto.commit", "false");
        props.put("auto.offset.reset", "earliest");
        return props;
    }

    private Map<String, Object> consumerPropsNoGroup() {
        Map<String, Object> props = new HashMap<>(kafkaProperties.buildConsumerProperties());
        props.put("group.id", "lag-probe-" + System.currentTimeMillis());
        props.put("enable.auto.commit", "false");
        return props;
    }

    private static List<TopicPartition> partitionsOf(Consumer<String, String> consumer, String topic) {
        List<PartitionInfo> infos = consumer.partitionsFor(topic);
        if (infos == null) {
            return List.of();
        }
        List<TopicPartition> out = new ArrayList<>(infos.size());
        for (PartitionInfo pi : infos) {
            out.add(new TopicPartition(topic, pi.partition()));
        }
        return out;
    }

    private static void seekPastCommitted(Consumer<String, String> consumer, List<TopicPartition> partitions) {
        consumer.committed(new java.util.HashSet<>(partitions)).forEach((tp, offset) -> {
            if (offset != null) {
                consumer.seek(tp, offset.offset() + 1);
            }
        });
    }

    private static String header(ConsumerRecord<String, String> rec, String key) {
        Header h = rec.headers().lastHeader(key);
        return h == null ? null : new String(h.value(), StandardCharsets.UTF_8);
    }

    private long pendingCount() {
        try (Consumer<String, String> consumer = new KafkaConsumer<>(consumerProps())) {
            List<TopicPartition> partitions = partitionsOf(consumer, DLQ_TOPIC);
            if (partitions.isEmpty()) {
                return 0;
            }
            Map<TopicPartition, Long> ends = consumer.endOffsets(partitions);
            var committed = consumer.committed(new java.util.HashSet<>(partitions));
            long pending = 0;
            for (TopicPartition tp : partitions) {
                long end = ends.getOrDefault(tp, 0L);
                var c = committed.get(tp);
                pending += Math.max(0, end - (c == null ? 0 : c.offset()));
            }
            return pending;
        } catch (Exception e) {
            log.info("[dlq] khong doc duoc lag DLQ: {}", e.getMessage());
            return 0;
        }
    }

    private static long counterOf(MeterRegistry registry, String name) {
        var counter = registry.find(name).counter();
        return counter == null ? 0 : (long) counter.count();
    }
}
