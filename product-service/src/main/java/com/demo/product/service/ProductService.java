package com.demo.product.service;

import com.demo.product.catalog.CatalogClient;
import com.demo.product.dto.ProductRequest;
import com.demo.product.entity.Product;
import com.demo.product.repository.ProductRepository;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

/**
 * Service ghi sản phẩm (WRITE-SIDE của CQRS).
 * <p>
 * - Chỉ ghi vào Postgres, KHÔNG ghi vào Elasticsearch ở đây.
 * - Việc đồng bộ sang ES do Debezium + Kafka + search-indexer lo (luồng CDC).
 * - Đây chính là câu trả lời cho câu hỏi phỏng vấn "sao không ghi thẳng vào ES?":
 *   để write nhanh/ổn định, read scale riêng, và có log CDC để replay.
 */
@Service
public class ProductService {

    private final ProductRepository repository;
    private final CatalogClient catalog;
    private final ObjectMapper mapper = new ObjectMapper();

    public ProductService(ProductRepository repository, CatalogClient catalog) {
        this.repository = repository;
        this.catalog = catalog;
    }

    /** Tạo mới sản phẩm. */
    @Transactional
    public Product create(ProductRequest req) {
        // Fail-fast: slug lạ thì chặn từ đầu, khỏi lưu rác vào DB/ES.
        catalog.requireValid(req.category(), req.brand());
        Product p = new Product();
        p.setName(req.name());
        p.setDescription(req.description());
        p.setPrice(req.price());
        p.setCategory(req.category());
        p.setBrand(req.brand());
        p.setAttributes(toJson(req.attributes()));
        return repository.save(p);
    }

    /** Cập nhật sản phẩm (404 nếu id không tồn tại). */
    @Transactional
    public Product update(Long id, ProductRequest req) {
        catalog.requireValid(req.category(), req.brand());
        Product p = repository.findById(id)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Khong thay san pham " + id));
        p.setName(req.name());
        p.setDescription(req.description());
        p.setPrice(req.price());
        p.setCategory(req.category());
        p.setBrand(req.brand());
        p.setAttributes(toJson(req.attributes()));
        return repository.save(p);
    }

    /** Map attributes -> JSON string (null/empty -> null để CDC gọn). */
    private String toJson(java.util.Map<String, String> attributes) {
        if (attributes == null || attributes.isEmpty()) {
            return null;
        }
        try {
            return mapper.writeValueAsString(attributes);
        } catch (Exception e) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST,
                    "attributes phai la map string don gian: " + e.getMessage());
        }
    }
}
