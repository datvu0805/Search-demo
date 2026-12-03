package com.demo.product.controller;

import co.elastic.clients.elasticsearch._types.FieldValue;
import co.elastic.clients.elasticsearch._types.query_dsl.BoolQuery;
import co.elastic.clients.json.JsonData;
import com.demo.product.dto.ProductRequest;
import com.demo.product.entity.Product;
import com.demo.product.repository.ProductRepository;
import com.demo.product.search.ProductDoc;
import com.demo.product.service.ProductService;
import jakarta.validation.Valid;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Sort;
import org.springframework.data.elasticsearch.NoSuchIndexException;
import org.springframework.data.elasticsearch.client.elc.NativeQuery;
import org.springframework.data.elasticsearch.client.elc.NativeQueryBuilder;
import org.springframework.data.elasticsearch.core.ElasticsearchOperations;
import org.springframework.data.elasticsearch.core.SearchHits;
import org.springframework.web.bind.annotation.*;

import java.math.BigDecimal;
import java.util.List;

/**
 * REST API của product-service.
 * <p>
 * - POST/PUT/DELETE : ghi vào Postgres (WRITE). ES sẽ có sau vài giây qua CDC.
 * - GET /search      : đọc từ Elasticsearch (READ) - đúng tinh thần CQRS.
 * - GET /{id}        : đọc Postgres để đối chiếu khi demo "vừa lưu xong, ES chưa kịp có".
 */
@RestController
@RequestMapping("/api/products")
public class ProductController {

    private final ProductService service;
    private final ProductRepository repository;
    private final ElasticsearchOperations es;

    public ProductController(ProductService service,
                             ProductRepository repository,
                             ElasticsearchOperations es) {
        this.service = service;
        this.repository = repository;
        this.es = es;
    }

    /** Tạo sản phẩm mới (ghi Postgres, ES sẽ có sau vài giây qua CDC). */
    @PostMapping
    public Product create(@Valid @RequestBody ProductRequest req) {
        return service.create(req);
    }

    /** Sửa sản phẩm. */
    @PutMapping("/{id}")
    public Product update(@PathVariable("id") Long id, @Valid @RequestBody ProductRequest req) {
        return service.update(id, req);
    }

    /**
     * Xóa sản phẩm (hard-delete).
     * <p>
     * - Debezium bắn event tombstone (op=d) lên Kafka, search-indexer xóa doc ES tương ứng.
     */
    @DeleteMapping("/{id}")
    public void delete(@PathVariable("id") Long id) {
        repository.deleteById(id);
    }

    /** Đọc trực tiếp từ DB để đối chiếu với ES (demo eventual consistency). */
    @GetMapping("/{id}")
    public Product byDb(@PathVariable("id") Long id) {
        return repository.findById(id).orElseThrow();
    }

    /** Kết quả search có phân trang cho UI. */
    public record SearchPage(List<ProductDoc> content, long total, int page, int size) {
    }

    /**
     * Search đọc từ Elasticsearch.
     * <p>
     * - q trống = match-all (để trang admin liệt kê).
     * - q có chữ = multi-match name (boost x2) + description.
     * - category/minPrice/maxPrice/inStock là filter (không ảnh hưởng điểm relevance).
     */
    @GetMapping("/search")
    public SearchPage search(
            @RequestParam(value = "q", defaultValue = "") String q,
            @RequestParam(value = "category", required = false) String category,
            @RequestParam(value = "minPrice", required = false) BigDecimal minPrice,
            @RequestParam(value = "maxPrice", required = false) BigDecimal maxPrice,
            @RequestParam(value = "inStock", required = false) Boolean inStock,
            @RequestParam(value = "sort", defaultValue = "newest") String sort,
            @RequestParam(value = "page", defaultValue = "0") int page,
            @RequestParam(value = "size", defaultValue = "10") int size) {

        int safePage = Math.max(page, 0);
        int safeSize = Math.min(Math.max(size, 1), 100);

        NativeQueryBuilder nb = NativeQuery.builder()
                .withPageable(PageRequest.of(safePage, safeSize, toSort(sort)));

        if (q == null || q.isBlank()) {
            nb.withQuery(qb -> qb.matchAll(ma -> ma));
        } else {
            String keyword = q.strip();
            nb.withQuery(qb -> qb.multiMatch(m -> m.fields("name^2", "description").query(keyword)));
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
