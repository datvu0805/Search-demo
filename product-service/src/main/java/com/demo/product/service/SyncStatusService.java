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
        var matchAll = NativeQuery.builder().withQuery(q -> q.matchAll(m -> m)).build();
        long esCount;
        try {
            esCount = es.count(matchAll, ProductDoc.class);
        } catch (NoSuchIndexException e) {
            esCount = 0; // index chưa có = chưa đồng bộ bản ghi nào
        }
        LagInfo lag = fetchLag();
        return new SyncStatus(pg, esCount, pg - esCount, lag.consumerLag(), lag.dlqPending());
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
     * Đối soát mẫu: lấy N sản phẩm mới nhất từ PG, multiGet doc ES tương ứng,
     * so từng field (price/category/brand) để bắt lệch mà đếm tổng không thấy.
     */
    public ReconcileReport reconcile(int sampleSize) {
        int safeSample = Math.min(Math.max(sampleSize, 1), 500);
        long pg = repository.count();
        long esCount;
        try {
            var matchAll = NativeQuery.builder().withQuery(q -> q.matchAll(m -> m)).build();
            esCount = es.count(matchAll, ProductDoc.class);
        } catch (NoSuchIndexException e) {
            esCount = 0;
        }
        List<Product> sample = repository.findAll(
                org.springframework.data.domain.PageRequest.of(0, safeSample,
                        org.springframework.data.domain.Sort.by(
                                org.springframework.data.domain.Sort.Direction.DESC, "id")))
                .getContent();
        Map<String, Product> byId = new LinkedHashMap<>();
        for (Product p : sample) {
            byId.put(String.valueOf(p.getId()), p);
        }
        List<String> mismatched = new ArrayList<>();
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
                if (d == null || !matches(e.getValue(), d)) {
                    mismatched.add(e.getKey());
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
                if (d == null) {
                    continue;
                }
                Integer qty = fetchStock(e.getKey());
                if (qty != null && !qty.equals(d.getStock()) && !mismatched.contains(e.getKey())) {
                    mismatched.add(e.getKey());
                }
                checked++;
            }
        } else {
            mismatched.addAll(byId.keySet());
        }
        return new ReconcileReport(pg, esCount, pg - esCount, byId.size(), mismatched);
    }

    private static boolean matches(Product p, ProductDoc d) {
        if (p.getPrice() == null || d.getPrice() == null) {
            return false;
        }
        if (Double.compare(p.getPrice().doubleValue(), d.getPrice()) != 0) {
            return false;
        }
        if (!Objects.equals(nullToEmpty(p.getCategory()), nullToEmpty(d.getCategory()))) {
            return false;
        }
        return Objects.equals(nullToEmpty(p.getBrand()), nullToEmpty(d.getBrand()));
    }

    /** Tồn hiện tại từ inventory-service (null = không đọc được -> bỏ qua, không tính lệch). */
    private static Integer fetchStock(String productId) {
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
