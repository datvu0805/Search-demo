package com.demo.product.search;

import java.math.BigDecimal;
import java.util.Map;

/**
 * Tham số search dùng chung cho cả search thường (ProductSearchService)
 * và search cursor PIT (CursorSearchService).
 */
public record SearchParams(
        String q,
        String category,
        String brand,
        BigDecimal minPrice,
        BigDecimal maxPrice,
        Boolean inStock,
        String warehouseId,
        Map<String, String> attrMap) {

    public SearchParams {
        attrMap = attrMap == null ? Map.of() : Map.copyOf(attrMap);
    }
}
