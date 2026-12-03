package com.demo.product.controller;

import com.demo.product.dto.ProductRequest;
import com.demo.product.dto.SearchPage;
import com.demo.product.dto.SyncStatus;
import com.demo.product.entity.Product;
import com.demo.product.repository.ProductRepository;
import com.demo.product.service.ProductSearchService;
import com.demo.product.service.ProductService;
import com.demo.product.service.SyncStatusService;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;

import java.math.BigDecimal;

/**
 * REST API của product-service — chỉ nhận request, validate, gọi service.
 * <p>
 * - POST/PUT/DELETE : ghi vào Postgres (WRITE). ES sẽ có sau vài giây qua CDC.
 * - GET /search      : đọc từ Elasticsearch (READ) - đúng tinh thần CQRS.
 * - GET /{id}        : đọc Postgres để đối chiếu khi demo "vừa lưu xong, ES chưa kịp có".
 * - GET /health/sync-status : độ trễ đồng bộ PG vs ES.
 */
@RestController
@RequestMapping("/api/products")
public class ProductController {

    private final ProductService service;
    private final ProductSearchService searchService;
    private final SyncStatusService syncService;
    private final ProductRepository repository;

    public ProductController(ProductService service,
                             ProductSearchService searchService,
                             SyncStatusService syncService,
                             ProductRepository repository) {
        this.service = service;
        this.searchService = searchService;
        this.syncService = syncService;
        this.repository = repository;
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
        return repository.findById(id)
                .orElseThrow(() -> new org.springframework.web.server.ResponseStatusException(
                        HttpStatus.NOT_FOUND, "Khong thay san pham " + id));
    }

    /** Search đọc từ Elasticsearch (mọi logic query nằm ở {@link ProductSearchService}). */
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
        return searchService.search(q, category, minPrice, maxPrice, inStock, sort, page, size);
    }
}
