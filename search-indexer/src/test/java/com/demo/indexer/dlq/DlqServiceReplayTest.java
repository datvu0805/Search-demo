package com.demo.indexer.dlq;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

/**
 * Task 1 (plan dlq-replay-offsets): replay chi commit offset cua ban ghi
 * da gui thanh cong (tung partition), theo tien to thanh cong lien tuc.
 */
class DlqServiceReplayTest {

    private static final String ORIG_TOPIC = "dbserver1.public.products";

    private DlqService service;
    private MockConsumer<String, String> consumer;
    private TopicPartition tp;

    @BeforeEach
    void setUp() {
        service = new DlqService(mock(KafkaTemplate.class), new KafkaProperties(), new SimpleMeterRegistry());
        consumer = new MockConsumer<>(OffsetResetStrategy.EARLIEST);
        tp = new TopicPartition(DlqService.DLQ_TOPIC, 0);
        consumer.updatePartitions(DlqService.DLQ_TOPIC,
                List.of(new PartitionInfo(DlqService.DLQ_TOPIC, 0, null, null, null)));
        consumer.assign(List.of(tp));
        consumer.updateBeginningOffsets(Map.of(tp, 0L));
    }

    private static ConsumerRecord<String, String> rec(long offset, boolean withHeader) {
        ConsumerRecord<String, String> r = new ConsumerRecord<>(
                DlqService.DLQ_TOPIC, 0, offset, "k" + offset, "{\"id\":" + offset + "}");
        if (withHeader) {
            r.headers().add(KafkaHeaders.DLT_ORIGINAL_TOPIC,
                    ORIG_TOPIC.getBytes(StandardCharsets.UTF_8));
        }
        return r;
    }

    @Test
    void replay_commitsOnlySuccessfulPrefix() {
        for (int i = 0; i < 20; i++) {
            consumer.addRecord(rec(i, true));
        }
        AtomicInteger sends = new AtomicInteger();
        DlqService.Sender failingSender = (topic, key, value) -> {
            if (sends.getAndIncrement() >= 5) {
                throw new RuntimeException("broker down");
            }
        };
        DlqService.ReplayResult r = service.replayFrom(consumer, failingSender, 20);
        assertThat(r.moved()).isEqualTo(5);
        assertThat(consumer.committed(Set.of(tp)).get(tp).offset()).isEqualTo(5L);
    }

    @Test
    void replay_skipsRecordWithoutOriginalTopicHeader() {
        consumer.addRecord(rec(0, true));
        consumer.addRecord(rec(1, false));
        consumer.addRecord(rec(2, true));
        AtomicInteger sends = new AtomicInteger();
        DlqService.Sender sender = (topic, key, value) -> {
            sends.getAndIncrement();
        };
        DlqService.ReplayResult r = service.replayFrom(consumer, sender, 10);
        assertThat(r.moved()).isEqualTo(2);
        assertThat(sends.get()).isEqualTo(2);
        assertThat(consumer.committed(Set.of(tp)).get(tp).offset()).isEqualTo(1L);
    }

    @Test
    void replay_missingHeaderFirst_freezesCommitButStillSendsLaterOffsets() {
        // Chinh sach da chot: record thieu header (offset 0) giu commit dung yen
        // (head-of-line-block) nhung record offset sau VAN DUOC GUI; replay sau
        // gui lai (trung lap co chu y, consumer idempotent chiu duoc).
        consumer.addRecord(rec(0, false));
        consumer.addRecord(rec(1, true));
        consumer.addRecord(rec(2, true));
        var sent = new ArrayList<String>();
        DlqService.Sender sender = (topic, key, value) -> sent.add(key);
        DlqService.ReplayResult r = service.replayFrom(consumer, sender, 10);
        assertThat(r.moved()).isEqualTo(2);
        assertThat(sent).containsExactly("k1", "k2");
        assertThat(r.note()).contains("thieu header");
        // Commit dong bang: khong vuot qua record thieu header.
        assertThat(consumer.committed(Set.of(tp)).get(tp)).isNull();

        // Replay sau (tu committed cu) gui lai ca 3 -> k1/k2 la duplicate co chu y.
        consumer.addRecord(rec(0, false));
        consumer.addRecord(rec(1, true));
        consumer.addRecord(rec(2, true));
        var resent = new ArrayList<String>();
        DlqService.ReplayResult r2 = service.replayFrom(consumer, (topic, key, value) -> resent.add(key), 10);
        assertThat(r2.moved()).isEqualTo(2);
        assertThat(resent).containsExactly("k1", "k2");
    }

    @Test
    void replay_resumesFromCommittedOffset() {
        // Khoa fix seekPastCommitted: committed offset = offset KE TIEP can doc.
        consumer.commitSync(Map.of(tp, new OffsetAndMetadata(5L)));
        for (int i = 5; i < 8; i++) {
            consumer.addRecord(rec(i, true));
        }
        var sentKeys = new ArrayList<String>();
        DlqService.Sender sender = (topic, key, value) -> sentKeys.add(key);
        DlqService.ReplayResult r = service.replayFrom(consumer, sender, 10);
        assertThat(r.moved()).isEqualTo(3);
        assertThat(sentKeys).containsExactly("k5", "k6", "k7");
        assertThat(consumer.committed(Set.of(tp)).get(tp).offset()).isEqualTo(8L);
    }
}
