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
        return new SyncStatus(pg, esCount, pg - esCount);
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

    private static String nullToEmpty(String s) {
        return s == null ? "" : s;
    }
}
