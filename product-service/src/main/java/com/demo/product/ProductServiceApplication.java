package com.demo.product;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Điểm khởi động product-service (cổng 8081).
 * <p>
 * - Kết nối Postgres (productdb) để ghi.
 * - Kết nối Elasticsearch để phục vụ API search.
 */
@SpringBootApplication
public class ProductServiceApplication {
    public static void main(String[] args) {
        SpringApplication.run(ProductServiceApplication.class, args);
    }
}
