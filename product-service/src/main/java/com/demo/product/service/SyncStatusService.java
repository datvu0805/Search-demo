package com.demo.product.service;

import com.demo.product.dto.ReconcileReport;
import com.demo.product.dto.SyncStatus;
import com.demo.product.entity.Product;
import com.demo.product.repository.ProductRepository;
import com.demo.product.search.ProductDoc;
import org.springframework.data.elasticsearch.NoSuchIndexException;
import org.springframework.data.elasticsearch.client.elc.NativeQuery;
import org.springframework.data.elasticsearch.core.ElasticsearchOperations;
import org.springframework.data.elasticsearch.core.MultiGetItem;
import org.springframework.data.elasticsearch.core.mapping.IndexCoordinates;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Nghiệp vụ quan sát độ trễ đồng bộ cho demo phỏng vấn.
 * <p>
 * - So sánh số dòng Postgres (nguồn sự thật) với số doc Elasticsearch (read-model).
 * - Chênh lệch = số event CDC đang nằm trên đường Kafka → ES (eventual consistency).
 */
@Service
public class SyncStatusService {

    private final ProductRepository repository;
    private final ElasticsearchOperations es;

    public SyncStatusService(ProductRepository repository, ElasticsearchOperations es) {
        this.repository = repository;
        this.es = es;
    }

    public SyncStatus getStatus() {
        long pg = repository.count();
        NativeQuery liveOnly = liveOnlyCountQuery();
        long esCount;
        try {
            esCount = es.count(liveOnly, ProductDoc.class);
        } catch (NoSuchIndexException e) {
            esCount = 0; // index chưa có = chưa đồng bộ bản ghi nào
        }
        LagInfo lag = fetchLag();
        return new SyncStatus(pg, esCount, pg - esCount, lag.consumerLag(), lag.dlqPending());
    }

    /**
     * Đếm doc còn sống: tombstone xóa mềm (deleted_at set) không tính vào
     * tổng read-model. PG chỉ đếm row sống nên ES cũng phải loại doc xóa
     * thì gap mới phản ánh đúng độ trễ CDC.
     */
    private static NativeQuery liveOnlyCountQuery() {
        return NativeQuery.builder()
                .withQuery(q -> q.bool(b -> b
                        .filter(f -> f.matchAll(m -> m))
                        .mustNot(m -> m.exists(e -> e.field("deleted_at")))))
                .build();
    }

    /**
     * Lag thật từ search-indexer /api/dlq/lag (best-effort: lỗi -> rỗng/-1,
     * không chặn sync-status). Đọc qua HTTP để product-service khỏi thêm
     * dependency kafka (indexer đã có sẵn AdminClient read-only).
     */
    private record LagInfo(Map<String, Long> consumerLag, long dlqPending) {
    }

    private static final java.net.http.HttpClient HTTP = java.net.http.HttpClient.newHttpClient();
    private static final com.fasterxml.jackson.databind.ObjectMapper JSON =
            new com.fasterxml.jackson.databind.ObjectMapper();

    private static LagInfo fetchLag() {
        String base = System.getenv("SEARCH_INDEXER_URL");
        if (base == null || base.isBlank()) {
            base = "http://localhost:8084";
        }
        try {
            var req = java.net.http.HttpRequest.newBuilder(
                    java.net.URI.create(base + "/api/dlq/lag"))
                    .timeout(java.time.Duration.ofSeconds(3))
                    .GET()
                    .build();
            var resp = HTTP.send(req, java.net.http.HttpResponse.BodyHandlers.ofString());
            if (resp.statusCode() != 200) {
                return new LagInfo(Map.of(), -1);
            }
            var node = JSON.readTree(resp.body());
            Map<String, Long> lag = new LinkedHashMap<>();
            var cl = node.path("consumerLag");
            if (cl.isObject()) {
                var it = cl.fields();
                while (it.hasNext()) {
                    var f = it.next();
                    lag.put(f.getKey(), f.getValue().asLong(-1));
                }
            }
            return new LagInfo(lag, node.path("dlqPending").asLong(-1));
        } catch (Exception e) {
            return new LagInfo(Map.of(), -1);
        }
    }

    /**
     * Đối soát mẫu: lấy N sản phẩm ở một trang NGẪU nhiên từ PG, multiGet doc ES
     * tương ứng, so từng field (price/category/brand/stock/stockTotal)
     * để bắt lệch mà đếm tổng không thấy. Random thay vì newest-N để mẫu đại diện
     * cả index (newest-N mù với lệch ở dữ liệu cũ).
     * <p>
     * {@code updatedAt} KHÔNG so: ES bị inventory event ghi đè bằng connector
     * capture time trong khi PG chỉ moves khi product write → skew hệ thống,
     * không phải drift.
     */
    public ReconcileReport reconcile(int sampleSize) {
        int safeSample = Math.min(Math.max(sampleSize, 1), 500);
        long pg = repository.count();
        long esCount;
        try {
            esCount = es.count(liveOnlyCountQuery(), ProductDoc.class);
        } catch (NoSuchIndexException e) {
            esCount = 0;
        }
        long totalPages = pg <= 0 ? 1 : (pg + safeSample - 1) / safeSample;
        int page = totalPages <= 1 ? 0
                : ThreadLocalRandom.current().nextInt((int) Math.min(totalPages, Integer.MAX_VALUE));
        List<Product> sample = repository.findAll(
                org.springframework.data.domain.PageRequest.of(page, safeSample,
                        org.springframework.data.domain.Sort.by(
                                org.springframework.data.domain.Sort.Direction.DESC, "id")))
                .getContent();
        Map<String, Product> byId = new LinkedHashMap<>();
        for (Product p : sample) {
            byId.put(String.valueOf(p.getId()), p);
        }
        List<String> mismatched = new ArrayList<>();
        Map<String, List<String>> detailMap = new LinkedHashMap<>();
        if (!byId.isEmpty() && esCount > 0) {
            var idsQuery = NativeQuery.builder().withIds(new ArrayList<>(byId.keySet())).build();
            List<MultiGetItem<ProductDoc>> items;
            try {
                items = es.multiGet(idsQuery, ProductDoc.class,
                        IndexCoordinates.of("products-read"));
            } catch (Exception e) {
                items = List.of();
            }
            Map<String, ProductDoc> docs = new LinkedHashMap<>();
            for (MultiGetItem<ProductDoc> item : items) {
                if (item != null && item.hasItem() && item.getItem() != null) {
                    ProductDoc d = item.getItem();
                    docs.put(d.getId(), d);
                }
            }
            for (var e : byId.entrySet()) {
                ProductDoc d = docs.get(e.getKey());
                if (d == null) {
                    mismatched.add(e.getKey());
                    detailMap.put(e.getKey(), new ArrayList<>(List.of("missing")));
                } else if (d.getDeletedAt() != null) {
                    // PG chỉ sample row sống: ES doc mang tombstone mà trùng id
                    // mẫu = lệch (hàng xóa không được tính là khớp).
                    mismatched.add(e.getKey());
                    detailMap.put(e.getKey(), new ArrayList<>(List.of("deleted")));
                } else {
                    List<String> fields = mismatchedFields(e.getValue(), d);
                    if (!fields.isEmpty()) {
                        mismatched.add(e.getKey());
                        detailMap.put(e.getKey(), fields);
                    }
                }
            }
            // So thêm stock (tồn nằm ở inventory-service, không có trong PG product):
            // tối đa 20 id + tổng budget 3s cho cả vòng (inventory chậm thì dừng sớm,
            // không treo endpoint), lỗi mạng thì bỏ qua (không tính là lệch).
            long deadline = System.currentTimeMillis() + 3000;
            int checked = 0;
            for (var e : byId.entrySet()) {
                if (checked >= 20 || System.currentTimeMillis() > deadline) {
                    break;
                }
                ProductDoc d = docs.get(e.getKey());
                if (d == null || d.getDeletedAt() != null) {
                    continue;
                }
                Integer qty = fetchStock(e.getKey());
                if (qty != null && !qty.equals(d.getStock())) {
                    if (!mismatched.contains(e.getKey())) {
                        mismatched.add(e.getKey());
                    }
                    detailMap.computeIfAbsent(e.getKey(), k -> new ArrayList<>()).add("stock");
                }
                checked++;
            }
        } else {
            mismatched.addAll(byId.keySet());
            for (String id : byId.keySet()) {
                detailMap.put(id, new ArrayList<>(List.of("missing")));
            }
        }
        List<ReconcileReport.FieldMismatch> details = new ArrayList<>();
        for (var e : byId.entrySet()) {
            List<String> fields = detailMap.get(e.getKey());
            if (fields != null) {
                details.add(new ReconcileReport.FieldMismatch(e.getKey(), List.copyOf(fields)));
            }
        }
        return new ReconcileReport(pg, esCount, pg - esCount, byId.size(), mismatched, details);
    }

    /**
     * Liệt kê field lệch giữa PG (nguồn sự thật) và ES doc, trong tập
     * {@code {price, category, brand, stockTotal}}.
     * Tồn đơn vị ({@code stock}) so riêng qua inventory-service vì không có trong PG.
     * {@code updatedAt} cố ý loại khỏi tập so: ES bị inventory event ghi đè bằng
     * connector capture time (skew hệ thống, không phải drift).
     */
    static List<String> mismatchedFields(Product p, ProductDoc d) {
        List<String> fields = new ArrayList<>();
        if (p.getPrice() == null || d.getPrice() == null
                || Double.compare(p.getPrice().doubleValue(), d.getPrice()) != 0) {
            fields.add("price");
        }
        if (!Objects.equals(nullToEmpty(p.getCategory()), nullToEmpty(d.getCategory()))) {
            fields.add("category");
        }
        if (!Objects.equals(nullToEmpty(p.getBrand()), nullToEmpty(d.getBrand()))) {
            fields.add("brand");
        }
        if (d.getStockByWarehouse() != null && !d.getStockByWarehouse().isEmpty()) {
            long nestedTotal = 0;
            for (var w : d.getStockByWarehouse()) {
                Object qty = w == null ? null : w.get("qty");
                if (qty instanceof Number n) {
                    nestedTotal += n.longValue();
                }
            }
            if (d.getStock() == null || nestedTotal != d.getStock()) {
                fields.add("stockTotal");
            }
        }
        return fields;
    }

    /** Tồn hiện tại từ inventory-service (null = không đọc được -> bỏ qua, không tính lệch). */
    Integer fetchStock(String productId) {
        String base = System.getenv("INVENTORY_HTTP_URL");
        if (base == null || base.isBlank()) {
            base = "http://localhost:8082";
        }
        try {
            var req = java.net.http.HttpRequest.newBuilder(
                    java.net.URI.create(base + "/api/inventory/" + productId))
                    .timeout(java.time.Duration.ofSeconds(1))
                    .GET()
                    .build();
            var resp = HTTP.send(req, java.net.http.HttpResponse.BodyHandlers.ofString());
            if (resp.statusCode() != 200) {
                return null;
            }
            var node = JSON.readTree(resp.body());
            return node.has("quantity") ? node.path("quantity").asInt() : null;
        } catch (Exception e) {
            return null;
        }
    }

    private static String nullToEmpty(String s) {
        return s == null ? "" : s;
    }
}
