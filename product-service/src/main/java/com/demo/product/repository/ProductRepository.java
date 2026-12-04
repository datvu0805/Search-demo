package com.demo.product.repository;

import com.demo.product.entity.Product;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;

/**
 * Repository truy cập bảng products.
 * <p>
 * - Chỉ dùng cho luồng WRITE (CRUD) và đọc đối chiếu khi demo eventual consistency.
 * - Luồng SEARCH dùng Elasticsearch, không qua interface này.
 */
public interface ProductRepository extends JpaRepository<Product, Long> {

    /**
     * Keyset page cho backfill gRPC: các product có id lớn hơn con trỏ,
     * sắp xếp id ASC. Ổn định hơn paging theo offset khi bảng đang ghi mới.
     */
    List<Product> findByIdGreaterThanOrderByIdAsc(Long id, Pageable pageable);
}
