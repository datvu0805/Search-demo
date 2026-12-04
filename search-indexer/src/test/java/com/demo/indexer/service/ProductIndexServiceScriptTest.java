package com.demo.indexer.service;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch.core.UpdateRequest;
import com.demo.indexer.document.ProductDocument;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.elasticsearch.core.ElasticsearchOperations;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;

/**
 * Task 2 (plan atomic-index-updates): product/inventory event phải đi qua
 * scripted {@code client.update} + upsert + {@code retryOnConflict(3)},
 * thay cho read-modify-write ({@code es.get} + {@code es.save}) cũ.
 */
@ExtendWith(MockitoExtension.class)
class ProductIndexServiceScriptTest {

    private static final ObjectMapper JSON = new ObjectMapper();

    @Mock
    ElasticsearchOperations es;
    @Mock
    ElasticsearchClient client;

    ProductIndexService service;

    @BeforeEach
    void setUp() {
        service = new ProductIndexService(es, client);
    }

    private static ObjectNode productPayload() {
        ObjectNode after = JSON.createObjectNode();
        after.put("id", "7");
        after.put("name", "Tai nghe Sony");
        after.put("brand", "sony");
        after.put("price", 100);
        after.put("category", "audio");
        after.put("updatedAt", 1700000000000L);
        ObjectNode payload = JSON.createObjectNode();
        payload.put("op", "c");
        payload.set("after", after);
        payload.put("ts_ms", 1700000000000L);
        return payload;
    }

    @Test
    @SuppressWarnings({"unchecked", "rawtypes"})
    void productEvent_sendsScriptedUpdateWithUpsert() throws Exception {
        service.applyProductEvent(productPayload());

        ArgumentCaptor<UpdateRequest> cap = ArgumentCaptor.forClass(UpdateRequest.class);
        verify(client).update(cap.capture(), eq(ProductDocument.class));
        UpdateRequest<ProductDocument, ProductDocument> req = cap.getValue();
        assertThat(req.retryOnConflict()).isEqualTo(3);
        assertThat(req.index()).isEqualTo("products-write");
        assertThat(req.id()).isEqualTo("7");
        assertThat(req.script()).isNotNull();
        assertThat(req.script().isInline()).isTrue();
        assertThat(req.script().inline().lang()).isEqualTo("painless");
        assertThat(req.upsert()).isNotNull();
        assertThat(req.upsert().getPid()).isEqualTo("7");
    }

    @Test
    @SuppressWarnings({"unchecked", "rawtypes"})
    void productEvent_enrichFailureDoesNotBlockUpdate() throws Exception {
        // Trong unit test khong co inventory-service (REST localhost:8082
        // refused, gRPC stub null) nen enrich suy bien ve stock-null; event
        // van phai di qua scripted update thay vi fail truoc client.update.
        service.applyProductEvent(productPayload());

        ArgumentCaptor<UpdateRequest> cap = ArgumentCaptor.forClass(UpdateRequest.class);
        verify(client).update(cap.capture(), eq(ProductDocument.class));
        UpdateRequest<ProductDocument, ProductDocument> req = cap.getValue();
        assertThat(req.retryOnConflict()).isEqualTo(3);
        assertThat(req.id()).isEqualTo("7");
        assertThat(req.script().inline().source()).contains("productVersion");
        assertThat(req.upsert()).isNotNull();
        assertThat(req.upsert().getPid()).isEqualTo("7");
    }

    @Test
    @SuppressWarnings({"unchecked", "rawtypes"})
    void inventoryEvent_sendsScriptedUpdateWithUpsert() throws Exception {
        ObjectNode after = JSON.createObjectNode();
        after.put("product_id", "7");
        after.put("quantity", 5);
        after.put("warehouse_id", "kho-hcm");
        ObjectNode payload = JSON.createObjectNode();
        payload.put("op", "c");
        payload.set("after", after);
        payload.put("ts_ms", 1700000001000L);

        service.applyInventoryEvent(payload);

        ArgumentCaptor<UpdateRequest> cap = ArgumentCaptor.forClass(UpdateRequest.class);
        verify(client).update(cap.capture(), eq(ProductDocument.class));
        UpdateRequest<ProductDocument, ProductDocument> req = cap.getValue();
        assertThat(req.retryOnConflict()).isEqualTo(3);
        assertThat(req.index()).isEqualTo("products-write");
        assertThat(req.id()).isEqualTo("7");
        assertThat(req.script()).isNotNull();
        assertThat(req.script().isInline()).isTrue();
        assertThat(req.upsert()).isNotNull();
        assertThat(req.upsert().getPid()).isEqualTo("7");
    }
}
