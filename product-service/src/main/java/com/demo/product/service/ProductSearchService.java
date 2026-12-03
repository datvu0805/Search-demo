package com.demo.product.service;

import co.elastic.clients.elasticsearch._types.FieldValue;
import co.elastic.clients.elasticsearch._types.query_dsl.BoolQuery;
import co.elastic.clients.json.JsonData;
import com.demo.product.dto.SearchPage;
import com.demo.product.search.ProductDoc;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Sort;
import org.springframework.data.elasticsearch.NoSuchIndexException;
import org.springframework.data.elasticsearch.client.elc.NativeQuery;
import org.springframework.data.elasticsearch.client.elc.NativeQueryBuilder;
import org.springframework.data.elasticsearch.core.ElasticsearchOperations;
import org.springframework.data.elasticsearch.core.SearchHits;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.util.List;

/**
 * Nghiệp vụ search (READ-SIDE của CQRS): đọc từ Elasticsearch.
 * <p>
 * - Controller chỉ nhận param/validate, mọi cách dựng query nằm ở đây.
 * - q trống = match-all (để trang admin liệt kê).
 * - q có chữ = multi-match name (boost x2) + description.
 * - category/minPrice/maxPrice/inStock là filter (không ảnh hưởng điểm relevance).
 */
@Service
public class ProductSearchService {

    private final ElasticsearchOperations es;

    public ProductSearchService(ElasticsearchOperations es) {
        this.es = es;
    }

    public SearchPage search(String q, String category, BigDecimal minPrice, BigDecimal maxPrice,
                             Boolean inStock, String sort, int page, int size) {
        int safePage = Math.max(page, 0);
        int safeSize = Math.min(Math.max(size, 1), 100);

        NativeQueryBuilder nb = NativeQuery.builder()
                .withPageable(PageRequest.of(safePage, safeSize, toSort(sort)));

        if (q == null || q.isBlank()) {
            nb.withQuery(qb -> qb.matchAll(ma -> ma));
        } else {
            String keyword = q.strip();
            // Khớp từ gộp CocCoc (boost cao) + khớp từng từ đơn (recall: gõ "dien" vẫn ra "Điện thoại").
            nb.withQuery(qb -> qb.multiMatch(m -> m.fields("name^2", "name.standard", "description", "description.standard")
                    .query(keyword)));
        }

        // Gộp mọi điều kiện vào ĐÚNG 1 filter (bool) vì builder chỉ giữ 1 filter duy nhất.
        BoolQuery.Builder filters = new BoolQuery.Builder();
        if (category != null && !category.isBlank()) {
            String c = category.strip();
            filters.filter(fb -> fb.term(t -> t.field("category").value(FieldValue.of(c))));
        }
        if (minPrice != null || maxPrice != null) {
            filters.filter(fb -> fb.range(r -> {
                var rb = r.field("price");
                if (minPrice != null) {
                    rb.gte(JsonData.of(minPrice.doubleValue()));
                }
                if (maxPrice != null) {
                    rb.lte(JsonData.of(maxPrice.doubleValue()));
                }
                return rb;
            }));
        }
        if (Boolean.TRUE.equals(inStock)) {
            filters.filter(fb -> fb.range(r -> r.field("stock").gt(JsonData.of(0))));
        }
        BoolQuery combined = filters.build();
        if (!combined.filter().isEmpty()) {
            nb.withFilter(qb -> qb.bool(combined));
        }

        SearchHits<ProductDoc> hits;
        try {
            hits = es.search(nb.build(), ProductDoc.class);
        } catch (NoSuchIndexException e) {
            // Index chưa có vì CDC chưa đẩy doc nào sang (vừa deploy / connector chưa chạy).
            return new SearchPage(List.of(), 0, safePage, safeSize);
        }
        List<ProductDoc> content = hits.stream().map(h -> h.getContent()).toList();
        return new SearchPage(content, hits.getTotalHits(), safePage, safeSize);
    }

    private static Sort toSort(String sort) {
        return switch (sort) {
            case "price_asc" -> Sort.by(Sort.Direction.ASC, "price");
            case "price_desc" -> Sort.by(Sort.Direction.DESC, "price");
            default -> Sort.by(Sort.Direction.DESC, "updatedAt"); // "newest"
        };
    }
}
