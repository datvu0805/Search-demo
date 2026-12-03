package com.demo.product.repository;

import com.demo.product.entity.Product;
import org.springframework.data.jpa.repository.JpaRepository;

/**
 * Repository truy cập bảng products.
 * <p>
 * - Chỉ dùng cho luồng WRITE (CRUD) và đọc đối chiếu khi demo eventual consistency.
 * - Luồng SEARCH dùng Elasticsearch, không qua interface này.
 */
public interface ProductRepository extends JpaRepository<Product, Long> {
}
