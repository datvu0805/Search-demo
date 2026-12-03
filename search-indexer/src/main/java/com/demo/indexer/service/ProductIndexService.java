package com.demo.indexer.service;

import com.demo.indexer.document.ProductDocument;
import com.demo.indexer.error.EsErrorClassifier;
import com.demo.inventory.grpc.InventoryProto;
import com.demo.inventory.grpc.InventoryServiceGrpc;
import com.fasterxml.jackson.databind.JsonNode;
import net.devh.boot.grpc.client.inject.GrpcClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.elasticsearch.core.ElasticsearchOperations;
import org.springframework.data.elasticsearch.core.mapping.IndexCoordinates;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.time.temporal.ChronoUnit;

/**
 * Nghiệp vụ đồng bộ CDC → Elasticsearch (READ-MODEL).
 * <p>
 * - Listener Kafka ({@code CdcConsumer}) chỉ parse event rồi delegate, không chứa nghiệp vụ.
 * - Ghi theo kiểu upsert + so sánh updatedAt để event cũ đến trễ không ghi đè event mới
 *   (Debezium key theo PK nên cùng productId luôn vào cùng partition = đúng thứ tự Kafka,
 *   guard updatedAt là lớp bảo vệ thêm cho lúc replay/snapshot).
 * - Chỉ case lành tính (doc chưa có / đã xóa) được bỏ qua; lỗi thật (ES sập, timeout)
 *   ném ra ngoài để error handler retry rồi đẩy DLQ — KHÔNG nuốt lỗi ở đây.
 */
@Service
public class ProductIndexService {

    private static final Logger log = LoggerFactory.getLogger(ProductIndexService.class);
    private static final IndexCoordinates PRODUCTS = IndexCoordinates.of("products-v2");

    private final ElasticsearchOperations es;

    /** gRPC sang inventory-service để enrich tồn kho khi doc ES chưa có (event inventory đến trễ). */
    @GrpcClient("inventory-service")
    private InventoryServiceGrpc.InventoryServiceBlockingStub stockClient;

    public ProductIndexService(ElasticsearchOperations es) {
        this.es = es;
    }

    /** Xử lý 1 event Debezium của bảng products (op = c/u/r/snapshot, d = delete). */
    public void applyProductEvent(JsonNode payload) throws Exception {
        String op = payload.path("op").asText("");
        JsonNode after = payload.path("after");
        if ("d".equals(op)) {
            // Xóa: lấy id từ "before" vì "after" đã null.
            String id = payload.path("before").path("id").asText(null);
            if (id != null) {
                try {
                    es.delete(id, PRODUCTS);
                } catch (Exception e) {
                    if (EsErrorClassifier.isNotFound(e)) {
                        log.info("[cdc] doc {} da khong ton tai, bo qua delete", id);
                    } else {
                        throw e;
                    }
                }
            }
            return;
        }
        if (after.isMissingNode() || after.isNull()) {
            return; // event tim đập (heartbeat) thì bỏ qua
        }

        String id = after.path("id").asText();
        Instant eventTime = instantOf(after.path("updatedAt"));
        // Version guard theo thời điểm Debezium bắt event (dùng chung helper với
        // nhánh inventory): replay/out-of-order không ghi đè bản mới hơn, kể cả
        // 2 update cùng millisecond (row time trùng nhau thì ts_ms phân định).
        long eventVersion = tsMsOf(payload, after);

        // Giữ stock hiện có: doc cũ còn thì lấy, chưa có thì hỏi inventory-service qua gRPC.
        ProductDocument existing = null;
        try {
            existing = es.get(id, ProductDocument.class);
        } catch (Exception e) {
            if (!EsErrorClassifier.isNotFound(e)) {
                throw e;
            }
            log.debug("[cdc] doc {} chua co tren ES", id);
        }
        if (existing != null && existing.getUpdatedAt() != null
                && eventTime.isBefore(existing.getUpdatedAt())) {
            log.info("[cdc] bo qua event product cu cho id={}", id);
            return;
        }
        // Version guard kiểu e-commerce: replay/out-of-order không ghi đè version mới hơn.
        if (existing != null && existing.getProductVersion() != null
                && existing.getProductVersion() > eventVersion) {
            log.info("[cdc] bo qua event product version cu cho id={}", id);
            return;
        }
        Integer stock = existing != null ? existing.getStock() : null;
        java.util.List<java.util.Map<String, Object>> entries =
                existing != null ? existing.getStockByWarehouse() : null;
        if (stock == null || entries == null) {
            // Enrich tồn kho qua REST inventory-service để snapshot cũng đủ
            // nested ngay từ đầu (không phụ thuộc thứ tự event product/inventory).
            StockRow row = fetchInventoryRow(id);
            if (row != null) {
                if (entries == null) {
                    java.util.Map<String, Object> e = new java.util.LinkedHashMap<>();
                    e.put("warehouseId", row.warehouseId() != null ? row.warehouseId() : "kho-chinh");
                    e.put("qty", row.quantity());
                    e.put("inStock", row.quantity() > 0);
                    entries = java.util.List.of(e);
                }
                if (stock == null) {
                    stock = row.quantity();
                }
            }
        }
        if (stock == null) {
            stock = fetchStock(id);
        }

        String name = after.path("name").asText("");
        String description = after.path("description").asText("");
        ProductDocument doc = new ProductDocument();
        doc.setId(id);
        doc.setPid(id);
        doc.setName(name);
        doc.setDescription(description);
        doc.setSearchText(joinNonBlank(name, description));
        doc.setNameNoaccent(stripAccents(name));
        doc.setBrand(nullableText(after, "brand"));
        doc.setBrandText(nullableText(after, "brand"));
        doc.setAttributes(parseAttributes(after));
        doc.setPrice(after.path("price").asDouble(0));
        doc.setCategory(after.path("category").asText(null));
        doc.setStock(stock);
        doc.setStockByWarehouse(entries);
        doc.setProductVersion(eventVersion);
        if (existing != null) {
            doc.setStockVersion(existing.getStockVersion());
        }
        doc.setUpdatedAt(eventTime);

        es.save(doc);
    }

    /**
     * Xử lý 1 event Debezium của bảng inventory: gộp tồn theo kho vào document ES.
     * <p>
     * - Read-modify-write (kiểu e-commerce): đọc doc hiện có, thay entry của kho này,
     *   giữ nguyên entry các kho khác, tổng stock = tổng qty.
     * - Doc chưa có (event inventory đến trước product, hoặc product đã bị xóa)
     *   thì bỏ qua — product event đến sau sẽ enrich tổng qua gRPC, inventory
     *   event tiếp theo sẽ dựng entry kho.
     */
    public void applyInventoryEvent(JsonNode payload) throws Exception {
        String op = payload.path("op").asText("");
        JsonNode after = payload.path("after");

        String productId;
        int qty;
        String warehouseId;
        if ("d".equals(op) || after.isMissingNode() || after.isNull()) {
            // Xóa dòng tồn kho = kho đó về 0 (giữ doc product để search vẫn thấy).
            productId = payload.path("before").path("product_id").asText(null);
            if (productId == null) {
                return;
            }
            qty = 0;
            warehouseId = warehouseOf(payload.path("before"));
        } else {
            productId = after.path("product_id").asText();
            qty = after.path("quantity").asInt(0);
            warehouseId = warehouseOf(after);
        }

        ProductDocument existing;
        try {
            existing = es.get(productId, ProductDocument.class);
        } catch (Exception e) {
            if (EsErrorClassifier.isNotFound(e)) {
                log.info("[cdc] patch stock cho {} that bai (doc chua co, se duoc enrich sau)", productId);
                return;
            }
            throw e;
        }
        if (existing == null) {
            log.info("[cdc] patch stock cho {} that bai (doc chua co, se duoc enrich sau)", productId);
            return;
        }

        // Version = thời điểm Debezium bắt event (ts_ms), KHÔNG phải now():
        // now() làm event cũ (replay/out-of-order) ghi đè stock mới.
        // Cùng-ms (2 update liên tiếp) thì arrival sau thắng; event cũ hơn luôn skip.
        long eventVersion = tsMsOf(payload, after);
        if (existing.getStockVersion() != null && existing.getStockVersion() > eventVersion) {
            log.info("[cdc] bo qua event inventory cu cho id={} (eventTs={} < stockVersion={})",
                    productId, eventVersion, existing.getStockVersion());
            return;
        }

        java.util.List<java.util.Map<String, Object>> entries = new java.util.ArrayList<>();
        if (existing.getStockByWarehouse() != null) {
            for (java.util.Map<String, Object> e : existing.getStockByWarehouse()) {
                if (e != null && !warehouseId.equals(String.valueOf(e.get("warehouseId")))) {
                    entries.add(new java.util.LinkedHashMap<>(e));
                }
            }
        }
        java.util.Map<String, Object> entry = new java.util.LinkedHashMap<>();
        entry.put("warehouseId", warehouseId);
        entry.put("qty", qty);
        entry.put("inStock", qty > 0);
        entries.add(entry);

        int total = 0;
        for (java.util.Map<String, Object> e : entries) {
            Object q = e.get("qty");
            if (q instanceof Number n) {
                total += n.intValue();
            }
        }
        existing.setStock(total);
        existing.setStockByWarehouse(entries);
        existing.setStockVersion(eventVersion);
        existing.setUpdatedAt(Instant.ofEpochMilli(eventVersion));
        es.save(existing);
    }

    /**
     * Thời điểm event CDC (millis): payload.ts_ms, fallback source.ts_ms,
     * fallback thời điểm row, cuối cùng now. Dùng chung cho cả 2 nhánh
     * product/inventory để replay/out-of-order không ghi đè bản mới hơn.
     */
    private static long tsMsOf(JsonNode payload, JsonNode after) {
        if (payload != null) {
            if (payload.has("ts_ms") && payload.path("ts_ms").isNumber()) {
                return payload.path("ts_ms").asLong();
            }
            JsonNode source = payload.path("source");
            if (source.has("ts_ms") && source.path("ts_ms").isNumber()) {
                return source.path("ts_ms").asLong();
            }
        }
        if (after != null && after.has("updatedAt") && after.path("updatedAt").isNumber()) {
            return after.path("updatedAt").asLong();
        }
        return Instant.now().truncatedTo(ChronoUnit.MILLIS).toEpochMilli();
    }

    /** warehouse_id từ event CDC, thiếu/null thì về kho mặc định. */
    private static String warehouseOf(JsonNode node) {
        if (node != null && node.has("warehouse_id") && !node.path("warehouse_id").isNull()) {
            String v = node.path("warehouse_id").asText("");
            if (!v.isBlank()) {
                return v;
            }
        }
        // Debezium có thể trả về tên cột warehouseId (camelCase) tùy cấu hình.
        if (node != null && node.has("warehouseId") && !node.path("warehouseId").isNull()) {
            String v = node.path("warehouseId").asText("");
            if (!v.isBlank()) {
                return v;
            }
        }
        return "kho-chinh";
    }

    /**
     * Debezium (pgoutput + JSON) serialize Instant thành epoch-milli (số).
     * Không parse được (snapshot cũ/null) thì dùng now (cắt về millis) để không chặn đồng bộ.
     * <p>
     * Mọi giá trị ghi xuống ES đều ở độ chính xác millis: converter đọc của SDE
     * không parse được nano-giây (9 chữ số thập phân).
     */
    private static Instant instantOf(JsonNode node) {
        if (node != null && node.isNumber()) {
            return Instant.ofEpochMilli(node.asLong());
        }
        return Instant.now().truncatedTo(ChronoUnit.MILLIS);
    }

    /**
     * Bỏ dấu tiếng Việt cho field dự phòng nameNoaccent (học từ e-commerce
     * ProductDocument.stripAccents): NFD tách combining marks rồi xóa,
     * riêng đ/Đ phải map tay vì NFD không tách được.
     * Bỏ dấu "thật" vẫn do asciifolding 2 phía index+query lo.
     */
    static String stripAccents(String input) {
        if (input == null) return null;
        String normalized = java.text.Normalizer
                .normalize(input, java.text.Normalizer.Form.NFD)
                .replaceAll("\\p{M}+", "");
        return normalized.replace('đ', 'd').replace('Đ', 'D');
    }

    private static String joinNonBlank(String... parts) {
        StringBuilder sb = new StringBuilder();
        for (String p : parts) {
            if (p != null && !p.isBlank()) {
                if (sb.length() > 0) sb.append(' ');
                sb.append(p.strip());
            }
        }
        return sb.toString();
    }

    private static String nullableText(JsonNode node, String field) {
        if (node == null || !node.has(field) || node.path(field).isNull()) return null;
        String v = node.path(field).asText("");
        return v.isBlank() ? null : v;
    }

    /**
     * Parse cột attributes (TEXT JSON map {"size":"M","color":"do"}) thành
     * nested [{name,value}]. Lỗi parse/mất cột → rỗng + warn, không chặn sync.
     */
    private static java.util.List<java.util.Map<String, String>> parseAttributes(JsonNode after) {
        if (after == null || !after.has("attributes") || after.path("attributes").isNull()) {
            return java.util.List.of();
        }
        try {
            com.fasterxml.jackson.databind.JsonNode n = after.path("attributes");
            java.util.Map<String, String> map;
            if (n.isTextual()) {
                String raw = n.asText().strip();
                if (raw.isEmpty()) {
                    return java.util.List.of();
                }
                map = JSON.readValue(raw, new com.fasterxml.jackson.core.type.TypeReference<>() {
                });
            } else if (n.isObject()) {
                map = JSON.convertValue(n, new com.fasterxml.jackson.core.type.TypeReference<>() {
                });
            } else {
                return java.util.List.of();
            }
            java.util.List<java.util.Map<String, String>> out = new java.util.ArrayList<>(map.size());
            for (var e : map.entrySet()) {
                if (e.getKey() == null || e.getValue() == null) {
                    continue;
                }
                java.util.Map<String, String> entry = new java.util.LinkedHashMap<>();
                entry.put("name", e.getKey());
                entry.put("value", e.getValue());
                out.add(entry);
            }
            return out;
        } catch (Exception ex) {
            log.warn("[cdc] parse attributes that bai, bo qua: {}", ex.getMessage());
            return java.util.List.of();
        }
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

    /** Dòng tồn kho đọc từ REST inventory-service (đủ warehouseId cho nested). */
    private record StockRow(int quantity, String warehouseId) {
    }

    private static final java.net.http.HttpClient HTTP = java.net.http.HttpClient.newHttpClient();
    private static final com.fasterxml.jackson.databind.ObjectMapper JSON =
            new com.fasterxml.jackson.databind.ObjectMapper();

    /**
     * Đọc 1 dòng tồn kho qua REST inventory-service.
     * Dùng khi product event đến mà doc ES chưa có nested (snapshot out-of-order):
     * có warehouseId nên dựng được entry kho ngay, không phải đợi event inventory.
     */
    private StockRow fetchInventoryRow(String productId) {
        String base = System.getenv("INVENTORY_HTTP_URL");
        if (base == null || base.isBlank()) {
            base = "http://localhost:8082";
        }
        try {
            var req = java.net.http.HttpRequest.newBuilder(
                    java.net.URI.create(base + "/api/inventory/" + productId))
                    .timeout(java.time.Duration.ofSeconds(3))
                    .GET()
                    .build();
            var resp = HTTP.send(req, java.net.http.HttpResponse.BodyHandlers.ofString());
            if (resp.statusCode() != 200) {
                return null;
            }
            JsonNode node = JSON.readTree(resp.body());
            return new StockRow(node.path("quantity").asInt(0),
                    nullableText(node, "warehouseId"));
        } catch (Exception e) {
            log.debug("[cdc] REST inventory({}) that bai: {}", productId, e.getMessage());
            return null;
        }
    }
}
