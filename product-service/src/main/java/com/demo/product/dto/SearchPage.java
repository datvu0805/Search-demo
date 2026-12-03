package com.demo.product.dto;

import com.demo.product.search.ProductDoc;

import java.util.List;

/**
 * Kết quả search có phân trang trả về cho UI.
 */
public record SearchPage(List<ProductDoc> content, long total, int page, int size, Facets facets) {
}
