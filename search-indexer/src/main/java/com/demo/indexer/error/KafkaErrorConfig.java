package com.demo.indexer.error;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.BeansException;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ConsumerRecordRecoverer;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;

/**
 * Retry giới hạn + backoff mũ + DLQ cho cả 2 listener CDC.
 * <p>
 * - Lần đầu lỗi + 3 lần retry (2s → 4s → 8s), hết thì vào DLQ `search.products.dlq`.
 * - Lỗi cứng (JSON sai, validation sai) vào DLQ ngay, không retry vô ích.
 *   Lỗi ES 4xx khác (vd 400 mapping) sẽ retry đủ 3 lần rồi mới vào DLQ —
 *   hơi phí nhưng kết quả cuối vẫn đúng (không mất event).
 * - Recoverer tự gắn header: topic/partition/offset gốc + loại/message/stacktrace exception.
 * - Counter `cdc.dlq.received` + `cdc.retry.attempts` cho dashboard (FE + Prometheus).
 * - Publish sang DLQ that bai: dem `cdc.dlq.publish_failed` + log error + nem
 *   lai (khong nuot loi; `DefaultErrorHandler.handleOne` se log tiep va tra
 *   ve false).
 * <p>
 * Gài vào factory có sẵn của Boot bằng BeanPostProcessor để không phụ thuộc
 * API customizer theo version.
 */
@Configuration
public class KafkaErrorConfig {

    private static final Logger log = LoggerFactory.getLogger(KafkaErrorConfig.class);

    public static final String DLQ_TOPIC = "search.products.dlq";
    private static final int MAX_RETRIES = 3;

    @Bean
    public DefaultErrorHandler kafkaErrorHandler(
            KafkaTemplate<String, String> template, MeterRegistry registry) {

        Counter retryCounter = Counter.builder("cdc.retry.attempts")
                .description("So lan retry CDC truoc khi thanh cong hoac vao DLQ")
                .register(registry);
        ConsumerRecordRecoverer countingRecoverer = dlqRecoverer(template, registry);

        ExponentialBackOffWithMaxRetries backOff = new ExponentialBackOffWithMaxRetries(MAX_RETRIES);
        backOff.setInitialInterval(2000L);
        backOff.setMultiplier(2.0);

        DefaultErrorHandler handler = new DefaultErrorHandler(countingRecoverer, backOff);
        handler.addNotRetryableExceptions(
                com.fasterxml.jackson.core.JsonProcessingException.class,
                IllegalArgumentException.class);
        handler.setRetryListeners((record, ex, deliveryAttempt) -> retryCounter.increment());
        return handler;
    }

    /**
     * Recoverer dem DLQ + dem publish-that-bai. Tach rieng (package-private)
     * de test goi thang — qua {@code DefaultErrorHandler.handleOne} khong
     * quan sat duoc rethrow vi handler nuot moi ngoai le tu recoverer.
     */
    ConsumerRecordRecoverer dlqRecoverer(KafkaTemplate<String, String> template, MeterRegistry registry) {
        Counter dlqCounter = Counter.builder("cdc.dlq.received")
                .description("So event CDC bi day sang DLQ")
                .register(registry);
        Counter dlqPublishFailed = Counter.builder("cdc.dlq.publish_failed")
                .description("So event CDC publish sang DLQ that bai")
                .register(registry);

        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(
                template,
                (record, ex) -> new TopicPartition(DLQ_TOPIC, Math.max(0, record.partition())));
        return (record, ex) -> {
            dlqCounter.increment();
            try {
                recoverer.accept(record, ex);
            } catch (Exception publishEx) {
                dlqPublishFailed.increment();
                log.error("[dlq] publish sang DLQ that bai (topic {} partition {} offset {}): {}",
                        record.topic(), record.partition(), record.offset(), publishEx.getMessage(), publishEx);
                throw publishEx;
            }
        };
    }

    @Bean
    public BeanPostProcessor kafkaErrorHandlerApplier(DefaultErrorHandler kafkaErrorHandler) {
        return new BeanPostProcessor() {
            @Override
            public Object postProcessAfterInitialization(Object bean, String beanName) throws BeansException {
                if (bean instanceof ConcurrentKafkaListenerContainerFactory<?, ?> factory) {
                    factory.setCommonErrorHandler(kafkaErrorHandler);
                }
                return bean;
            }
        };
    }
}
