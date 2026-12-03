package com.demo.indexer.consumer;

import com.demo.indexer.service.ProductIndexService;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Adapter Kafka: nghe event CDC rồi delegate cho {@link ProductIndexService}.
 * <p>
 * - Không chứa nghiệp vụ: chỉ tách envelope Debezium `{ payload: {...} }` rồi gọi service.
 * - Lỗi thật ném ra ngoài để error handler retry có backoff rồi đẩy DLQ.
 */
@Component
public class CdcConsumer {

    private final ProductIndexService indexService;
    private final ObjectMapper mapper = new ObjectMapper();

    public CdcConsumer(ProductIndexService indexService) {
        this.indexService = indexService;
    }

    /** Nghe thay đổi bảng products (topic do Debezium sinh ra). */
    @KafkaListener(topics = "dbserver1.public.products", groupId = "search-indexer")
    public void onProduct(String message) throws Exception {
        JsonNode payload = mapper.readTree(message).path("payload");
        indexService.applyProductEvent(payload);
    }

    /** Nghe thay đổi bảng inventory: service chỉ patch field stock của document ES. */
    @KafkaListener(topics = "dbserver2.public.inventory", groupId = "search-indexer")
    public void onInventory(String message) throws Exception {
        JsonNode payload = mapper.readTree(message).path("payload");
        indexService.applyInventoryEvent(payload);
    }
}
