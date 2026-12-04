package com.demo.indexer.service;

import com.demo.indexer.document.ProductDocument;
import com.demo.indexer.error.EsErrorClassifier;
import com.demo.inventory.grpc.InventoryProto;
import com.demo.inventory.grpc.InventoryServiceGrpc;
import com.fasterxml.jackson.databind.JsonNode;
import net.devh.boot.grpc.client.inject.GrpcClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.elasticsearch.core.ElasticsearchOperations;
import org.springframework.data.elasticsearch.core.mapping.IndexCoordinates;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.time.temporal.ChronoUnit;

/**
 * Nghiệp vụ đồng bộ CDC → Elasticsearch (READ-MODEL).
 * <p>
 * - Listener Kafka ({@code CdcConsumer}) chỉ parse event rồi delegate, không chứa nghiệp vụ.
 * - Ghi atomic per-doc bằng scripted update + upsert + retry_on_conflict=3:
 *   guard version chạy trong Painless nên 2 event đồng thời không mất update,
 *   event cũ đến trễ không ghi đè event mới (last-write-wins khi cùng version).
 * - Chỉ case lành tính (doc chưa có / đã xóa) được bỏ qua; lỗi thật (ES sập, timeout)
 *   ném ra ngoài để error handler retry rồi đẩy DLQ — KHÔNG nuốt lỗi ở đây.
 */
@Service
public class ProductIndexService {

    private static final Logger log = LoggerFactory.getLogger(ProductIndexService.class);
    /** Ghi qua alias ghi (do IndexInitializer trỏ sang index versioned mục tiêu). */
    private static final IndexCoordinates PRODUCTS =
            IndexCoordinates.of(com.demo.indexer.init.IndexInitializer.WRITE_ALIAS);

    private final ElasticsearchOperations es;

    /**
     * Raw ES Java client cho scripted update (atomic per-doc, guard version
     * trong Painless). Inject qua constructor cùng {@code ElasticsearchOperations}
     * — cùng cách {@code IndexInitializer} nhận cả hai bean (fail-fast: thiếu
     * bean nào Spring lỗi ngay lúc startup). Constructor 1-arg giữ lại cho
     * tương thích test dựng tay (client null → {@code requireClient()} báo
     * lỗi rõ thay vì NPE).
     */
    private final co.elastic.clients.elasticsearch.ElasticsearchClient client;

    /** gRPC sang inventory-service để enrich tồn kho khi doc ES chưa có (event inventory đến trễ). */
    @GrpcClient("inventory-service")
    private InventoryServiceGrpc.InventoryServiceBlockingStub stockClient;

    /**
     * Migration live-switch (Task 3): khi dual-write bật, mọi write (product /
     * delete / inventory, cả scripted update lẫn save fallback) được fan-out
     * thêm 1 bản sang target index. Optional injection để test dựng tay và
     * profile không-migration vẫn chạy bình thường (null = tắt).
     */
    private volatile com.demo.indexer.migration.MigrationService migrationService;

    @Autowired(required = false)
    public void setMigrationService(com.demo.indexer.migration.MigrationService migrationService) {
        this.migrationService = migrationService;
    }

    public ProductIndexService(ElasticsearchOperations es) {
        this(es, null);
    }

    @Autowired
    public ProductIndexService(
            ElasticsearchOperations es,
            co.elastic.clients.elasticsearch.ElasticsearchClient client) {
        this.es = es;
        this.client = client;
    }

    /** Xử lý 1 event Debezium của bảng products (op = c/u/r/snapshot, d = delete). */
    public void applyProductEvent(JsonNode payload) throws Exception {
        String op = payload.path("op").asText("");
        JsonNode after = payload.path("after");
        if ("d".equals(op)) {
            // Soft-delete: scripted update set tombstone deleted_at (thay cho
            // es.delete cũ) — event cũ đến sau delete không dựng lại doc,
            // event product mới hơn được resurrect (guard trong Painless).
            // Version = ts_ms (helper chung), upsert mang deleted_at để doc
            // chưa tồn tại vẫn có tombstone. Tombstone không cần enrich tồn
            // kho; retryOnConflict(3) như mọi write khác.
            String id = payload.path("before").path("id").asText(null);
            if (id != null) {
                long deleteVersion = tsMsOf(payload, payload.path("before"));
                java.util.Map<String, Object> params = EsUpdateScripts.deleteParams(
                        deleteVersion, Instant.ofEpochMilli(deleteVersion));
                ProductDocument upsert = new ProductDocument();
                upsert.setId(id);
                upsert.setPid(id);
                upsert.setDeletedAt(Instant.ofEpochMilli(deleteVersion));
                upsert.setProductVersion(deleteVersion);
                upsert.setUpdatedAt(Instant.ofEpochMilli(deleteVersion));
                co.elastic.clients.elasticsearch.core.UpdateRequest<ProductDocument, ProductDocument> req =
                        new co.elastic.clients.elasticsearch.core.UpdateRequest.Builder<ProductDocument, ProductDocument>()
                                .index(com.demo.indexer.init.IndexInitializer.WRITE_ALIAS)
                                .id(id)
                                .script(EsUpdateScripts.deleteScript(params))
                                .upsert(upsert)
                                .retryOnConflict(3)
                                .build();
                try {
                    requireClient().update(req, ProductDocument.class);
                    fanOutUpdate(req);
                } catch (Exception e) {
                    if (EsErrorClassifier.isNotFound(e)) {
                        es.save(upsert, PRODUCTS);
                        fanOutSave(upsert);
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
        // nhánh inventory): guard chạy TRONG Painless script (so params.pv với
        // ctx._source.productVersion) nên 2 event đồng thời không mất update,
        // replay/out-of-order không ghi đè bản mới hơn.
        long eventVersion = tsMsOf(payload, after);

        String name = after.path("name").asText("");
        String description = after.path("description").asText("");
        java.util.Map<String, Object> params = EsUpdateScripts.productParams(
                name,
                description,
                joinNonBlank(name, description),
                stripAccents(name),
                nullableText(after, "brand"),
                nullableText(after, "brand"),
                parseAttributes(after),
                after.path("price").asDouble(0),
                after.path("category").asText(null),
                eventVersion,
                eventTime);

        // Upsert = doc đầy đủ cho lần update đầu (doc chưa có): enrich tồn kho
        // qua REST/gRPC như cũ để snapshot cũng đủ nested ngay từ đầu.
        ProductDocument upsert = new ProductDocument();
        upsert.setId(id);
        upsert.setPid(id);
        upsert.setName(name);
        upsert.setDescription(description);
        upsert.setSearchText(joinNonBlank(name, description));
        upsert.setNameNoaccent(stripAccents(name));
        upsert.setBrand(nullableText(after, "brand"));
        upsert.setBrandText(nullableText(after, "brand"));
        upsert.setAttributes(parseAttributes(after));
        upsert.setPrice(after.path("price").asDouble(0));
        upsert.setCategory(after.path("category").asText(null));
        // Enrich chi nuoi upsert (upsert chi dung khi doc chua co — script bo
        // qua upsert tren doc da ton tai): loi enrich suy bien ve stock-null,
        // KHONG chan scripted update; inventory event den sau se patch sau.
        try {
            StockRow row = fetchInventoryRow(id);
            if (row != null) {
                java.util.Map<String, Object> e = new java.util.LinkedHashMap<>();
                e.put("warehouseId", row.warehouseId() != null ? row.warehouseId() : "kho-chinh");
                e.put("qty", row.quantity());
                e.put("inStock", row.quantity() > 0);
                upsert.setStockByWarehouse(java.util.List.of(e));
                upsert.setStock(row.quantity());
            } else {
                upsert.setStock(fetchStock(id));
            }
        } catch (Exception e) {
            log.info("[cdc] enrich ton kho cho upsert {} that bai, de stock null: {}",
                    id, e.getMessage());
        }
        upsert.setProductVersion(eventVersion);
        upsert.setUpdatedAt(eventTime);

        // NOTE (soft-delete): event cũ đến sau delete (stale post-delete) bị
        // guard Painless chặn (deleted_at != null && pv <= deleted_at) nên
        // không hồi sinh doc; chỉ event mới hơn (tái tạo thật) mới resurrect.
        co.elastic.clients.elasticsearch.core.UpdateRequest<ProductDocument, ProductDocument> req =
                new co.elastic.clients.elasticsearch.core.UpdateRequest.Builder<ProductDocument, ProductDocument>()
                        .index(com.demo.indexer.init.IndexInitializer.WRITE_ALIAS)
                        .id(id)
                        .script(EsUpdateScripts.productScript(params))
                        .upsert(upsert)
                        .retryOnConflict(3)
                        .build();
        try {
            requireClient().update(req, ProductDocument.class);
            fanOutUpdate(req);
        } catch (Exception e) {
            if (EsErrorClassifier.isNotFound(e)) {
                // Hiếm (update kèm upsert không 404 khi index còn) — index doc đầy đủ.
                es.save(upsert, PRODUCTS);
                fanOutSave(upsert);
            } else {
                throw e;
            }
        }
    }

    /**
     * Xử lý 1 event Debezium của bảng inventory: gộp tồn theo kho vào document ES.
     * <p>
     * - Scripted update (atomic per-doc, kiểu e-commerce): script Painless thay
     *   entry của kho này, giữ nguyên entry các kho khác, tổng stock = tổng qty.
     *   Guard version chạy trong script nên không cần {@code es.get} trước.
     * - Doc chưa có (event inventory đến trước product) thì upsert dựng stub
     *   stock; product event đến sau sẽ điền nhóm product-fields (script product
     *   không chạm nhóm stock và ngược lại).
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

        // Version = thời điểm Debezium bắt event (ts_ms), KHÔNG phải now():
        // now() làm event cũ (replay/out-of-order) ghi đè stock mới.
        // Cùng-ms (2 update liên tiếp) thì arrival sau thắng; event cũ hơn luôn skip.
        long eventVersion = tsMsOf(payload, after);
        java.util.Map<String, Object> params = EsUpdateScripts.stockParams(
                warehouseId, qty, eventVersion, Instant.ofEpochMilli(eventVersion));

        // Upsert stub cho lần update đầu (doc chưa có): entry kho này + tổng.
        ProductDocument upsert = new ProductDocument();
        upsert.setId(productId);
        upsert.setPid(productId);
        java.util.Map<String, Object> entry = new java.util.LinkedHashMap<>();
        entry.put("warehouseId", warehouseId);
        entry.put("qty", qty);
        entry.put("inStock", qty > 0);
        upsert.setStockByWarehouse(java.util.List.of(entry));
        upsert.setStock(qty);
        upsert.setStockVersion(eventVersion);
        upsert.setUpdatedAt(Instant.ofEpochMilli(eventVersion));

        // NOTE (soft-delete): event inventory trên doc đã xóa bị guard Painless
        // chặn (kể cả event mới) nên không hồi sinh doc; chỉ product event mới
        // hơn mới resurrect, tồn kho theo sau qua event inventory tiếp theo.
        co.elastic.clients.elasticsearch.core.UpdateRequest<ProductDocument, ProductDocument> req =
                new co.elastic.clients.elasticsearch.core.UpdateRequest.Builder<ProductDocument, ProductDocument>()
                        .index(com.demo.indexer.init.IndexInitializer.WRITE_ALIAS)
                        .id(productId)
                        .script(stockScript(params))
                        .upsert(upsert)
                        .retryOnConflict(3)
                        .build();
        try {
            requireClient().update(req, ProductDocument.class);
            fanOutUpdate(req);
        } catch (Exception e) {
            if (EsErrorClassifier.isNotFound(e)) {
                es.save(upsert, PRODUCTS);
                fanOutSave(upsert);
            } else {
                throw e;
            }
        }
    }

    /** Fail loud thay vì NPE nếu ai đó dựng service mà quên inject raw client. */
    private co.elastic.clients.elasticsearch.ElasticsearchClient requireClient() {
        if (client == null) {
            throw new IllegalStateException(
                    "[cdc] ElasticsearchClient chua duoc inject (thieu bean ElasticsearchClient cho constructor 2-arg)");
        }
        return client;
    }

    /**
     * Fan-out scripted update sang dual-write target khi migration bật (Task 3).
     * Copy nguyên script/upsert/id/retryOnConflict, chỉ đổi index. Lỗi dual-write
     * KHÔNG chặn primary (degrade-and-continue): log warn rồi thôi.
     */
    private void fanOutUpdate(
            co.elastic.clients.elasticsearch.core.UpdateRequest<ProductDocument, ProductDocument> req) {
        String target = dualWriteTarget();
        if (target == null) {
            return;
        }
        try {
            var copy = new co.elastic.clients.elasticsearch.core.UpdateRequest
                    .Builder<ProductDocument, ProductDocument>()
                    .index(target)
                    .id(req.id())
                    .script(req.script())
                    .upsert(req.upsert());
            if (req.retryOnConflict() != null) {
                copy.retryOnConflict(req.retryOnConflict());
            }
            requireClient().update(copy.build(), ProductDocument.class);
        } catch (Exception e) {
            log.warn("[cdc] dual-write update {} -> {} that bai (primary van ok, degrade): {}",
                    req.id(), target, e.getMessage());
        }
    }

    /**
     * Fan-out save-fallback (doc chưa có / index mất) sang dual-write target.
     * Cũng degrade-and-continue như {@link #fanOutUpdate}.
     */
    private void fanOutSave(ProductDocument upsert) {
        String target = dualWriteTarget();
        if (target == null) {
            return;
        }
        try {
            es.save(upsert, IndexCoordinates.of(target));
        } catch (Exception e) {
            log.warn("[cdc] dual-write save {} -> {} that bai (primary van ok, degrade): {}",
                    upsert.getId(), target, e.getMessage());
        }
    }

    /** Dual-write target từ MigrationService, null = tắt (không fan-out). */
    private String dualWriteTarget() {
        com.demo.indexer.migration.MigrationService ms = this.migrationService;
        if (ms == null) {
            return null;
        }
        String target = ms.getDualWriteTarget();
        return (target == null || target.isBlank()) ? null : target;
    }

    /**
     * Script stock kèm params. {@code EsUpdateScripts.stockScript()} (Task 1) chỉ
     * giữ source + lang dùng chung; params từng event gắn riêng ở đây vì mỗi
     * update có warehouseId/qty/version khác nhau.
     */
    private static co.elastic.clients.elasticsearch._types.Script stockScript(
            java.util.Map<String, Object> params) {
        co.elastic.clients.elasticsearch._types.InlineScript base =
                EsUpdateScripts.stockScript().inline();
        java.util.Map<String, co.elastic.clients.json.JsonData> jsonParams =
                new java.util.LinkedHashMap<>();
        params.forEach((k, v) -> jsonParams.put(k,
                v == null ? co.elastic.clients.json.JsonData.of(jakarta.json.JsonValue.NULL)
                        : co.elastic.clients.json.JsonData.of(v)));
        return co.elastic.clients.elasticsearch._types.Script.of(b -> b.inline(
                i -> i.lang(base.lang()).source(base.source()).params(jsonParams)));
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
