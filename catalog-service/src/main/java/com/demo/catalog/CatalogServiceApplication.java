package com.demo.catalog;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Catalog-service: chủ sở hữu master data danh mục + thương hiệu.
 * <p>
 * - product-service chỉ lưu slug (category/brand), muốn biết tên đẹp hay
 *   kiểm tra slug có tồn tại thì gọi sang đây (fail-fast lúc tạo/sửa SP).
 * - Mỗi service 1 DB riêng đúng chuẩn microservice (catalogdb).
 */
@SpringBootApplication
public class CatalogServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(CatalogServiceApplication.class, args);
    }
}
