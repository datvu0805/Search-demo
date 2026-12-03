package com.demo.product.controller;

import com.demo.product.dto.ProductRequest;
import com.demo.product.dto.CursorPage;
import com.demo.product.dto.SearchPage;
import com.demo.product.dto.SyncStatus;
import com.demo.product.entity.Product;
import com.demo.product.repository.ProductRepository;
import com.demo.product.service.CursorSearchService;
import com.demo.product.service.ProductSearchService;
import com.demo.product.service.ProductService;
import com.demo.product.service.SyncStatusService;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;

/**
 * REST API của product-service — chỉ nhận request, validate, gọi service.
 * <p>
 * - POST/PUT/DELETE : ghi vào Postgres (WRITE). ES sẽ có sau vài giây qua CDC.
 * - GET /search      : đọc từ Elasticsearch (READ) - đúng tinh thần CQRS.
 * - GET /suggest     : gợi ý gõ trước (prefix), hơn cả e-commerce.
 * - GET /{id}        : đọc Postgres để đối chiếu khi demo "vừa lưu xong, ES chưa kịp có".
 * - GET /health/sync-status : độ trễ đồng bộ PG vs ES.
 */
@RestController
@RequestMapping("/api/products")
public class ProductController {

    private final ProductService service;
    private final ProductSearchService searchService;
    private final CursorSearchService cursorService;
    private final SyncStatusService syncService;
    private final ProductRepository repository;

    public ProductController(ProductService service,
                             ProductSearchService searchService,
                             CursorSearchService cursorService,
                             SyncStatusService syncService,
                             ProductRepository repository) {
        this.service = service;
        this.searchService = searchService;
        this.cursorService = cursorService;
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

    /**
     * Search đọc từ Elasticsearch (mọi logic query nằm ở {@link ProductSearchService}).
     * <p>
     * - sort mặc định: có q → relevance (điểm ES), không q → newest.
     * - Trang quá sâu (page*size &gt; 1000) bị chặn 400: lấy sortValues của
     *   bản ghi cuối làm searchAfter (kèm page=0) để đi tiếp — kiểu cursor
     *   học từ e-commerce, tránh deep-paging lệch/chậm.
     */
    @GetMapping("/search")
    public SearchPage search(
            @RequestParam(value = "q", defaultValue = "") String q,
            @RequestParam(value = "category", required = false) String category,
            @RequestParam(value = "brand", required = false) String brand,
            @RequestParam(value = "minPrice", required = false) BigDecimal minPrice,
            @RequestParam(value = "maxPrice", required = false) BigDecimal maxPrice,
            @RequestParam(value = "inStock", required = false) Boolean inStock,
            @RequestParam(value = "warehouseId", required = false) String warehouseId,
            @RequestParam(value = "attrs", required = false) String attrs,
            @RequestParam(value = "sort", defaultValue = "score") String sort,
            @RequestParam(value = "page", defaultValue = "0") int page,
            @RequestParam(value = "size", defaultValue = "10") int size,
            @RequestParam(value = "searchAfter", required = false) String searchAfter) {
        return searchService.search(q, category, brand, minPrice, maxPrice, inStock, warehouseId, attrs, sort, page, size, searchAfter);
    }

    /** Gợi ý tên sản phẩm khi đang gõ (dùng cho autocomplete ở UI). */
    @GetMapping("/suggest")
    public Map<String, Object> suggest(
            @RequestParam(value = "q", defaultValue = "") String q,
            @RequestParam(value = "size", defaultValue = "8") int size) {
        List<String> items = searchService.suggest(q, size);
        return Map.of("q", q, "suggestions", items);
    }

    /**
     * Tìm kiếm phân trang bằng cursor PIT (kiểu catalog e-commerce):
     * lần đầu không truyền cursor, các lần sau truyền nextCursor.
     * Cursor gắn với đúng 1 bộ lọc (đổi filter/sort thì bỏ cursor).
     * Dùng khi cần lật nhiều trang liên tục mà không sợ lệch/trùng.
     */
    @GetMapping("/search/cursor")
    public CursorPage searchCursor(
            @RequestParam(value = "q", defaultValue = "") String q,
            @RequestParam(value = "category", required = false) String category,
            @RequestParam(value = "brand", required = false) String brand,
            @RequestParam(value = "minPrice", required = false) BigDecimal minPrice,
            @RequestParam(value = "maxPrice", required = false) BigDecimal maxPrice,
            @RequestParam(value = "inStock", required = false) Boolean inStock,
            @RequestParam(value = "warehouseId", required = false) String warehouseId,
            @RequestParam(value = "attrs", required = false) String attrs,
            @RequestParam(value = "sort", defaultValue = "score") String sort,
            @RequestParam(value = "size", defaultValue = "20") int size,
            @RequestParam(value = "cursor", required = false) String cursor) {
        return cursorService.search(q, category, brand, minPrice, maxPrice,
                inStock, warehouseId, attrs, sort, size, cursor);
    }
}
