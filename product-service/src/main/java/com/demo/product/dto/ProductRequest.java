package com.demo.product.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Positive;

import java.math.BigDecimal;
import java.util.Map;

/**
 * Dữ liệu tạo/sửa sản phẩm từ UI gửi lên.
 * <p>
 * - Không chứa tồn kho: kho nằm ở inventory-service, lấy qua gRPC.
 * - attributes: map biến thể, ví dụ {"size":"M","color":"do"} (nullable).
 */
public record ProductRequest(
        @NotBlank(message = "name không được trống") String name,
        String description,
        @Positive(message = "price phải > 0") BigDecimal price,
        String category,
        String brand,
        Map<String, String> attributes) {
}
