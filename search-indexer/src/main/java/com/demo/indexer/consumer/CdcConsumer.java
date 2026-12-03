package com.demo.indexer.consumer;

import com.demo.indexer.document.ProductDocument;
import com.demo.inventory.grpc.InventoryProto;
import com.demo.inventory.grpc.InventoryServiceGrpc;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import net.devh.boot.grpc.client.inject.GrpcClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.elasticsearch.core.ElasticsearchOperations;
import org.springframework.data.elasticsearch.core.document.Document;
import org.springframework.data.elasticsearch.core.mapping.IndexCoordinates;
import org.springframework.data.elasticsearch.core.query.UpdateQuery;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.time.Instant;

/**
 * Consumer nghe event CDC từ Kafka rồi đồng bộ sang Elasticsearch.
 * <p>
 * Luồng chuẩn cho demo phỏng vấn:
 * <pre>
 * Postgres WAL --(Debezium)--> Kafka topic --(hàm này)--> Elasticsearch
 * </pre>
 * - Topic product: dbserver1.public.products (Debezium tự đặt theo database + bảng).
 * - Topic inventory: dbserver2.public.inventory.
 * - Payload Debezium có dạng { "payload": { "op": "c/u/d", "after": {...}, "before": {...}, "ts_ms": ... } }.
 * - op = d nghĩa là xóa: xóa document tương ứng trên ES.
 * - Ghi theo kiểu upsert + so sánh updatedAt để event cũ đến trễ không ghi đè event mới
 *   (Debezium key theo PK nên cùng productId luôn vào cùng partition = đúng thứ tự Kafka,
 *   guard updatedAt là lớp bảo vệ thêm cho lúc replay/snapshot).
 */
@Component
public class CdcConsumer {

    private static final Logger log = LoggerFactory.getLogger(CdcConsumer.class);
    private static final IndexCoordinates PRODUCTS = IndexCoordinates.of("products");

    private final ElasticsearchOperations es;
    private final ObjectMapper mapper = new ObjectMapper();

    /** gRPC sang inventory-service để enrich tồn kho khi doc ES chưa có (event inventory đến trễ). */
    @GrpcClient("inventory-service")
    private InventoryServiceGrpc.InventoryServiceBlockingStub stockClient;

    public CdcConsumer(ElasticsearchOperations es) {
        this.es = es;
    }

    /** Nghe thay đổi bảng products (topic do Debezium sinh ra). */
    @KafkaListener(topics = "dbserver1.public.products", groupId = "search-indexer")
    public void onProduct(String message) {
        try {
            JsonNode root = mapper.readTree(message);
            JsonNode payload = root.path("payload");
            String op = payload.path("op").asText(""); // c=create, u=update, d=delete, r=snapshot

            JsonNode after = payload.path("after");
            if ("d".equals(op)) {
                // Xóa: lấy id từ "before" vì "after" đã null.
                String id = payload.path("before").path("id").asText(null);
                if (id != null) {
                    try {
                        es.delete(id, PRODUCTS);
                    } catch (Exception e) {
                        log.warn("[cdc] xoa doc {} that bai (co the chua ton tai): {}", id, e.getMessage());
                    }
                }
                return;
            }
            if (after.isMissingNode() || after.isNull()) {
                return; // event tim đập (heartbeat) thì bỏ qua
            }

            String id = after.path("id").asText();
            Instant eventTime = instantOf(after.path("updatedAt"));

            // Giữ stock hiện có: doc cũ còn thì lấy, chưa có thì hỏi inventory-service qua gRPC.
            ProductDocument existing = null;
            try {
                existing = es.get(id, ProductDocument.class);
            } catch (Exception e) {
                log.debug("[cdc] doc {} chua co tren ES", id);
            }
            if (existing != null && existing.getUpdatedAt() != null
                    && eventTime.isBefore(existing.getUpdatedAt())) {
                log.info("[cdc] bo qua event product cu cho id={}", id);
                return;
            }
            Integer stock = existing != null ? existing.getStock() : null;
            if (stock == null) {
                stock = fetchStock(id);
            }

            ProductDocument doc = new ProductDocument();
            doc.setId(id);
            doc.setName(after.path("name").asText(""));
            doc.setDescription(after.path("description").asText(""));
            doc.setPrice(after.path("price").asDouble(0));
            doc.setCategory(after.path("category").asText(null));
            doc.setStock(stock);
            doc.setUpdatedAt(eventTime);

            es.save(doc);
        } catch (Exception e) {
            // Nuốt lỗi để consumer không kẹt vòng retry vô hạn làm demo đứng hình;
            // production thay bằng DLQ + alert (ghi chú trong README).
            log.error("[cdc] loi xu ly event product, bo qua message: {}", e.getMessage());
        }
    }

    /**
     * Nghe thay đổi bảng inventory: chỉ patch field stock của document ES.
     * <p>
     * - Dùng partial-update (không upsert) để không tạo doc "ma" thiếu name/price
     *   khi event inventory đến trước event product, và không ghi đè khi product đã bị xóa.
     */
    @KafkaListener(topics = "dbserver2.public.inventory", groupId = "search-indexer")
    public void onInventory(String message) {
        try {
            JsonNode root = mapper.readTree(message);
            JsonNode payload = root.path("payload");
            String op = payload.path("op").asText("");
            JsonNode after = payload.path("after");

            String productId;
            int qty;
            if ("d".equals(op) || after.isMissingNode() || after.isNull()) {
                // Xóa dòng tồn kho = coi như hết hàng (giữ doc product để search vẫn thấy).
                productId = payload.path("before").path("product_id").asText(null);
                if (productId == null) {
                    return;
                }
                qty = 0;
            } else {
                productId = after.path("product_id").asText();
                qty = after.path("quantity").asInt(0);
            }

            Document doc = Document.create();
            doc.put("stock", qty);
            doc.put("updatedAt", Instant.now().toString());
            UpdateQuery update = UpdateQuery.builder(productId)
                    .withDocument(doc)
                    .withDocAsUpsert(false) // doc chưa có thì thôi, đợi event product tạo
                    .build();
            try {
                es.update(update, PRODUCTS);
            } catch (Exception e) {
                log.info("[cdc] patch stock cho {} that bai (doc chua co, se duoc enrich sau): {}",
                        productId, e.getMessage());
            }
        } catch (Exception e) {
            log.error("[cdc] loi xu ly event inventory, bo qua message: {}", e.getMessage());
        }
    }

    /**
     * Debezium (pgoutput + JSON) serialize Instant thành epoch-milli (số).
     * Không parse được (snapshot cũ/null) thì dùng now để không chặn đồng bộ.
     */
    private static Instant instantOf(JsonNode node) {
        if (node != null && node.isNumber()) {
            return Instant.ofEpochMilli(node.asLong());
        }
        return Instant.now();
    }

    /** Hỏi tồn kho hiện tại qua gRPC; lỗi thì trả null để event inventory patch sau. */
    private Integer fetchStock(String productId) {
        try {
            long pid = Long.parseLong(productId);
            return stockClient.getStock(
                    InventoryProto.GetStockRequest.newBuilder().setProductId(pid).build()).getQuantity();
        } catch (Exception e) {
            log.info("[cdc] gRPC getStock({}) that bai, de stock null: {}", productId, e.getMessage());
            return null;
        }
    }
}
