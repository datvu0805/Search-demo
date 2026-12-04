package com.demo.product.service;

import com.demo.product.dto.SearchPage;
import com.demo.product.search.ProductDoc;
import com.demo.product.search.SearchParams;
import com.demo.product.search.SearchQueryBuilder;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Sort;
import org.springframework.data.elasticsearch.NoSuchIndexException;
import org.springframework.data.elasticsearch.client.elc.NativeQuery;
import org.springframework.data.elasticsearch.client.elc.NativeQueryBuilder;
import org.springframework.data.elasticsearch.core.ElasticsearchOperations;
import org.springframework.data.elasticsearch.core.SearchHits;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;

/**
 * Nghiệp vụ search (READ-SIDE của CQRS): đọc từ Elasticsearch.
 * <p>
 * - Controller chỉ nhận param/validate, mọi cách dựng query nằm ở đây.
 * - q trống = match-all (để trang admin liệt kê).
 * - q có chữ = bool should + minimum_should_match=1: clause precision
 *   (best_fields AND + fuzz, giữ hành vi typo/không dấu cũ) + clause recall
 *   synonym (OR, search_analyzer vi_search) + should phrase tên/mô tả gộp,
 *   term pid exact, match brand_text (chỉ cộng điểm, filter giữ nguyên).
 * - category/brand/minPrice/maxPrice/inStock/attrs là filter (không ảnh hưởng điểm relevance).
 * - sort mặc định khi có q = relevance (điểm ES); sort newest/priceAsc/priceDesc/bestseller
 *   khi user chọn. Mọi sort đều tie-break pid (keyword copy của _id,
 *   vì ES cấm sort trực tiếp _id) để cursor ổn định.
 * - Chặn deep-paging (from &gt; 1000): dùng search_after để đi tiếp.
 */
@Service
public class ProductSearchService {

    /** ES từ chối from sâu: ép dùng cursor thay vì page lớn (học từ e-commerce MAX_FROM). */
    static final long MAX_FROM = 1000L;
    static final int MAX_SIZE = 50;

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final Logger log = LoggerFactory.getLogger(ProductSearchService.class);

    private final ElasticsearchOperations es;

    public ProductSearchService(ElasticsearchOperations es) {
        this.es = es;
    }

    public SearchPage search(String q, String category, String brand,
                             BigDecimal minPrice, BigDecimal maxPrice,
                             Boolean inStock, String warehouseId,
                             String attrs,
                             String sort, int page, int size,
                             String searchAfter) {
        int safePage = Math.max(page, 0);
        int safeSize = Math.min(Math.max(size, 1), MAX_SIZE);
        long from = (long) safePage * safeSize;
        boolean hasCursor = searchAfter != null && !searchAfter.isBlank();
        if (!hasCursor && from > MAX_FROM) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST,
                    "Trang qua sau (from=" + from + "): dung searchAfter de di tiep, khong dung page lon");
        }
        if (hasCursor && safePage != 0) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST,
                    "searchAfter di kem page=0 (cursor da dinh vi trang, khong cong don offset)");
        }

        Sort springSort = toSort(sort, q);
        NativeQueryBuilder nb = NativeQuery.builder()
                .withPageable(springSort == null
                        ? PageRequest.of(safePage, safeSize)
                        : PageRequest.of(safePage, safeSize, springSort));

        java.util.Map<String, String> attrMap;
        try {
            attrMap = com.demo.product.dto.Facets.parseAttrs(attrs);
        } catch (IllegalArgumentException e) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, e.getMessage());
        }
        SearchParams params = new SearchParams(q, category, brand,
                minPrice, maxPrice, inStock, warehouseId, attrMap);
        nb.withQuery(qb -> {
            SearchQueryBuilder.applyQuery(qb, params);
            return qb;
        });
        SearchQueryBuilder.facetAggregations().forEach(nb::withAggregation);

        NativeQuery query = nb.build();
        if (hasCursor) {
            query.setSearchAfter(parseSearchAfter(searchAfter));
        }

        SearchHits<ProductDoc> hits;
        try {
            hits = es.search(query, ProductDoc.class);
        } catch (NoSuchIndexException e) {
            // Index chưa có vì CDC chưa đẩy doc nào sang (vừa deploy / connector chưa chạy).
            return new SearchPage(List.of(), 0, safePage, safeSize, com.demo.product.dto.Facets.empty());
        }
        List<ProductDoc> content = hits.stream().map(h -> h.getContent()).toList();
        return new SearchPage(content, hits.getTotalHits(), safePage, safeSize,
                com.demo.product.dto.Facets.parse(unwrapAggs(hits)));
    }

    @SuppressWarnings("unchecked")
    private static java.util.Map<String, co.elastic.clients.elasticsearch._types.aggregations.Aggregate> unwrapAggs(
            SearchHits<ProductDoc> hits) {
        try {
            if (hits.getAggregations() instanceof org.springframework.data.elasticsearch.client.elc.ElasticsearchAggregations ea) {
                java.util.Map<String, co.elastic.clients.elasticsearch._types.aggregations.Aggregate> out =
                        new java.util.LinkedHashMap<>();
                ea.aggregationsAsMap().forEach((k, v) -> out.put(k, v.aggregation().getAggregate()));
                return out;
            }
        } catch (Exception e) {
            log.warn("[search] khong doc duoc aggs (facet rong): {}", e.getMessage());
            // Không đọc được agg -> facet rỗng, không chặn search.
        }
        return java.util.Map.of();
    }

    /**
     * Gợi ý gõ trước (suggest-as-you-type) — hơn cả e-commerce (bên đó mới
     * khai báo field mà chưa có endpoint dùng): bool_prefix trên
     * name để gõ dở chữ vẫn gợi ý ngay, không cần đổi mapping.
     */
    public List<String> suggest(String q, int size) {
        int safeSize = Math.min(Math.max(size, 1), 10);
        if (q == null || q.isBlank()) {
            return List.of();
        }
        String keyword = q.strip();
        NativeQuery query = NativeQuery.builder()
                .withQuery(qb -> qb.multiMatch(m -> m
                        .fields("name^3", "name.standard", "searchText")
                        .query(keyword)
                        .type(co.elastic.clients.elasticsearch._types.query_dsl.TextQueryType.BoolPrefix)))
                // Xóa mềm: suggest cũng loại hàng đã xóa (suggest dựng tay,
                // không qua SearchQueryBuilder nên thêm filter riêng).
                .withFilter(fb -> fb.bool(b -> b
                        .mustNot(m -> m.exists(e -> e.field("deleted_at")))))
                .withPageable(PageRequest.of(0, safeSize))
                .build();
        try {
            SearchHits<ProductDoc> hits = es.search(query, ProductDoc.class);
            List<String> out = new ArrayList<>();
            for (var h : hits) {
                String name = h.getContent().getName();
                if (name != null && !out.contains(name)) {
                    out.add(name);
                }
            }
            return out;
        } catch (NoSuchIndexException e) {
            return List.of();
        }
    }

    /**
     * sort = "score" (mặc định khi có q) → null = relevance của ES.
     * Các sort còn lại đều tie-break pid (keyword copy của _id,
     * vì ES cấm sort trực tiếp _id) để thứ tự ổn định cho cursor.
     */
    private static Sort toSort(String sort, String q) {
        boolean hasQuery = q != null && !q.isBlank();
        if (sort == null || sort.isBlank() || "score".equals(sort)) {
            // Có q mà không chọn sort → relevance. Không q (trang admin) → newest.
            if (hasQuery) {
                return null;
            }
            return Sort.by(Sort.Direction.DESC, "updatedAt").and(Sort.by(Sort.Direction.ASC, "pid"));
        }
        return switch (sort) {
            case "price_asc" -> Sort.by(Sort.Direction.ASC, "price").and(Sort.by(Sort.Direction.ASC, "pid"));
            case "price_desc" -> Sort.by(Sort.Direction.DESC, "price").and(Sort.by(Sort.Direction.ASC, "pid"));
            case "bestseller" -> Sort.by(Sort.Direction.DESC, "stock").and(Sort.by(Sort.Direction.ASC, "pid"));
            default -> Sort.by(Sort.Direction.DESC, "updatedAt").and(Sort.by(Sort.Direction.ASC, "pid")); // "newest"
        };
    }

    private static List<Object> parseSearchAfter(String raw) {
        try {
            List<Object> list = MAPPER.readValue(raw, new TypeReference<List<Object>>() {
            });
            if (list.isEmpty()) {
                throw new ResponseStatusException(HttpStatus.BAD_REQUEST,
                        "searchAfter phai la JSON array khong rong (vi du: [\"2026-01-01\", \"123\"])");
            }
            return list;
        } catch (ResponseStatusException e) {
            throw e;
        } catch (Exception e) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST,
                    "searchAfter phai la JSON array (vi du: [\"2026-01-01\", \"123\"])", e);
        }
    }
}
