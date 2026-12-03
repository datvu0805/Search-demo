package com.demo.indexer.error;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.common.TopicPartition;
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
 * <p>
 * Gài vào factory có sẵn của Boot bằng BeanPostProcessor để không phụ thuộc
 * API customizer theo version.
 */
@Configuration
public class KafkaErrorConfig {

    public static final String DLQ_TOPIC = "search.products.dlq";
    private static final int MAX_RETRIES = 3;

    @Bean
    public DefaultErrorHandler kafkaErrorHandler(
            KafkaTemplate<String, String> template, MeterRegistry registry) {

        Counter dlqCounter = Counter.builder("cdc.dlq.received")
                .description("So event CDC bi day sang DLQ")
                .register(registry);
        Counter retryCounter = Counter.builder("cdc.retry.attempts")
                .description("So lan retry CDC truoc khi thanh cong hoac vao DLQ")
                .register(registry);

        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(
                template,
                (record, ex) -> new TopicPartition(DLQ_TOPIC, Math.max(0, record.partition())));
        ConsumerRecordRecoverer countingRecoverer = (record, ex) -> {
            dlqCounter.increment();
            recoverer.accept(record, ex);
        };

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
