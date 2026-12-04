package com.demo.indexer.error;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ConsumerRecordRecoverer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Task 2 (plan dlq-replay-offsets): publish sang DLQ that bai phai dem
 * counter `cdc.dlq.publish_failed` va nem lai loi (khong nuot).
 * <p>
 * Goi thang recoverer vi {@code DefaultErrorHandler.handleOne} nuot moi
 * ngoai le tu recoverer (tra ve false) nen khong quan sat duoc rethrow
 * qua handler.
 */
class KafkaErrorConfigTest {

    @Test
    void dlqPublishFailure_incrementsCounterAndRethrows() {
        @SuppressWarnings("unchecked")
        KafkaTemplate<String, String> template = mock(KafkaTemplate.class);
        when(template.send(any(ProducerRecord.class)))
                .thenThrow(new KafkaException("broker down"));
        SimpleMeterRegistry registry = new SimpleMeterRegistry();

        ConsumerRecordRecoverer recoverer =
                new KafkaErrorConfig().dlqRecoverer(template, registry);
        ConsumerRecord<String, String> record =
                new ConsumerRecord<>("dbserver1.public.products", 0, 0L, "k1", "{bad}");

        // Loi cung (JSON hong) -> vao recoverer ngay.
        assertThatThrownBy(() -> recoverer.accept(record, new IllegalArgumentException("bad json")))
                .isInstanceOf(org.springframework.kafka.KafkaException.class);

        var failed = registry.find("cdc.dlq.publish_failed").counter();
        assertThat(failed).isNotNull();
        assertThat(failed.count()).isEqualTo(1.0);
    }

    @Test
    void dlqPublishFailure_validationError_alsoCounted() {
        @SuppressWarnings("unchecked")
        KafkaTemplate<String, String> template = mock(KafkaTemplate.class);
        when(template.send(any(ProducerRecord.class)))
                .thenThrow(new KafkaException("broker down"));
        SimpleMeterRegistry registry = new SimpleMeterRegistry();

        ConsumerRecordRecoverer recoverer =
                new KafkaErrorConfig().dlqRecoverer(template, registry);
        ConsumerRecord<String, String> record =
                new ConsumerRecord<>("dbserver1.public.products", 0, 0L, "k1", "{bad}");

        // Loi validation -> vao recoverer ngay.
        assertThatThrownBy(() -> recoverer.accept(record, new IllegalArgumentException("validation failed")))
                .isInstanceOf(org.springframework.kafka.KafkaException.class);

        var failed = registry.find("cdc.dlq.publish_failed").counter();
        assertThat(failed).isNotNull();
        assertThat(failed.count()).isEqualTo(1.0);
    }
}
