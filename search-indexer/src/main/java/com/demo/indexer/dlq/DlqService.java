package com.demo.indexer.dlq;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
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
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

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

    public record DlqStats(long retryAttempts, long dlqReceived, long dlqPending, long replayed,
                           long dlqPublishFailed) {
    }

    public record ReplayResult(int moved, String note) {
    }

    /** Gui 1 event ve topic goc. Nem loi neu gui that bai. */
    @FunctionalInterface
    public interface Sender {
        void send(String topic, String key, String value) throws Exception;
    }

    /** Đọc tối đa max message mới từ DLQ rồi bắn lại topic gốc, giữ nguyên key. */
    public ReplayResult replay(int max) {
        Map<String, Object> props = consumerProps();
        try (Consumer<String, String> consumer = new KafkaConsumer<>(props)) {
            return replayFrom(consumer,
                    (topic, key, value) -> template.send(new ProducerRecord<>(topic, key, value)).get(), max);
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new IllegalStateException("Replay DLQ that bai: " + e.getMessage(), e);
        }
    }

    /**
     * Loi replay thuan: doc tu committed offset, gui tuan tu tung partition,
     * chi commit tien to thanh cong lien tuc moi partition.
     * <p>
     * Ngu nghia da chot (controller ruling, khong thuong luong lai):
     * <ul>
     *   <li>(a) Khong bao gio nem loi khi sender hong — commit phan thanh cong
     *       truoc, dong bang commit cua partition hong, dung poll tiep va tra
     *       {@link ReplayResult} binh thuong voi note ghi {@code moved/total +
     *       partition/offset + ly do}.</li>
     *   <li>(b) Record thieu header topic goc = skip (log warn): khong dem
     *       {@code moved}, khong cho commit cua partition vuot qua no, nhung
     *       record offset sau van duoc gui.</li>
     *   <li>(c) Sender nem loi chi dung partition do trong batch hien tai,
     *       nhung huy moi poll ke tiep cho MOI partition (tranh quay nong
     *       vao sender hong; operator retry tu offset da commit).</li>
     * </ul>
     */
    ReplayResult replayFrom(Consumer<String, String> consumer, Sender sender, int max) {
        List<TopicPartition> partitions = partitionsOf(consumer, DLQ_TOPIC);
        if (partitions.isEmpty()) {
            return new ReplayResult(0, "DLQ chua ton tai (chua co loi nao)");
        }
        consumer.assign(partitions);
        consumer.seekToBeginning(partitions);
        // Bỏ qua message đã replay ở lần trước (theo offset đã commit của group).
        seekPastCommitted(consumer, partitions);

        int moved = 0;
        int total = 0;
        String failure = null;
        boolean senderDown = false;
        Map<TopicPartition, OffsetAndMetadata> commits = new HashMap<>();
        // Partition da gap ban loi: commit dong bang o tien to thanh cong (khong qua mat no).
        Map<TopicPartition, Boolean> broken = new HashMap<>();
        // Partition dung han vi sender hong: bo qua record con lai cua no.
        Set<TopicPartition> halted = new HashSet<>();
        long deadline = System.currentTimeMillis() + 20_000;
        while (!senderDown && moved < max && System.currentTimeMillis() < deadline) {
            ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(2));
            if (records.isEmpty()) {
                break;
            }
            // Gom theo partition, giu thu tu offset trong tung partition.
            Map<TopicPartition, List<ConsumerRecord<String, String>>> byPartition = new LinkedHashMap<>();
            for (ConsumerRecord<String, String> rec : records) {
                byPartition.computeIfAbsent(new TopicPartition(rec.topic(), rec.partition()),
                        k -> new ArrayList<>()).add(rec);
            }
            boolean stop = false;
            for (Map.Entry<TopicPartition, List<ConsumerRecord<String, String>>> e : byPartition.entrySet()) {
                TopicPartition tp = e.getKey();
                for (ConsumerRecord<String, String> rec : e.getValue()) {
                    if (moved >= max) {
                        stop = true;
                        break;
                    }
                    if (halted.contains(tp)) {
                        continue;
                    }
                    total++;
                    String originalTopic = header(rec, KafkaHeaders.DLT_ORIGINAL_TOPIC);
                    if (originalTopic == null) {
                        // CHINH SACH DA CHOT (xem javadoc replayFrom, khong doi hanh vi):
                        // record thieu header giu commit DUNG YEN (head-of-line-block
                        // cho commit cua partition nay): record offset sau VAN DUOC GUI
                        // tiep, nhung commit khong vuot qua no -> replay sau se gui
                        // lai (trung lap co chu y; consumer chinh idempotent theo
                        // id + guard version nen chiu duoc).
                        log.warn("[dlq] bo qua message thieu header topic goc (offset {})", rec.offset());
                        // Dong bang commit (khong qua mat no) nhung KHONG chan
                        // record sau / partition khac.
                        broken.put(tp, true);
                        if (failure == null) {
                            failure = "thieu header topic goc (partition " + tp.partition()
                                    + " offset " + rec.offset() + ")";
                        }
                        continue;
                    }
                    try {
                        sender.send(originalTopic, rec.key(), rec.value());
                    } catch (Exception ex) {
                        log.warn("[dlq] replay that bai (partition {} offset {}): {}",
                                tp.partition(), rec.offset(), ex.getMessage());
                        broken.put(tp, true);
                        halted.add(tp);
                        if (failure == null) {
                            failure = "sender that bai (partition " + tp.partition()
                                    + " offset " + rec.offset() + "): " + ex.getMessage();
                        }
                        // Dung partition nay; het batch thi dung han de khoi quay
                        // GUI vao sender hong (van commit phan thanh cong).
                        senderDown = true;
                        break;
                    }
                    replayedCounter.increment();
                    moved++;
                    if (!broken.getOrDefault(tp, false)) {
                        // Tien to thanh cong lien tuc: partition da broken thi
                        // KHONG tien commit (giữ head-of-line-block, xem tren).
                        commits.put(tp, new OffsetAndMetadata(rec.offset() + 1));
                    }
                }
                if (stop || senderDown) {
                    break;
                }
            }
            if (stop) {
                break;
            }
        }
        if (!commits.isEmpty()) {
            consumer.commitSync(commits);
        }
        if (moved == 0) {
            return new ReplayResult(0, failure == null
                    ? "Khong co message DLQ moi"
                    : "Khong replay duoc message nao (0/" + total + "): " + failure);
        }
        return new ReplayResult(moved, failure == null
                ? "Da ban lai " + moved + "/" + total + " event ve topic goc"
                : "Da ban lai " + moved + "/" + total + " event ve topic goc (dung som: " + failure + ")");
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
                counterOf(registry, "cdc.dlq.replayed"),
                counterOf(registry, "cdc.dlq.publish_failed"));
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
                // Committed offset = offset KE TIEP can doc (quy uoc Kafka,
                // khop voi commitSync(map offset+1) va pendingCount).
                consumer.seek(tp, offset.offset());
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
