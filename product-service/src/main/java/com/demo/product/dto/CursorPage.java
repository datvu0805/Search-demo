package com.demo.product.dto;

import com.demo.product.search.ProductDoc;

import java.util.List;

/**
 * Trang kết quả cursor (PIT + search_after, học từ catalog e-commerce):
 * client cầm nextCursor gọi tiếp, không bao giờ dùng page sâu.
 */
public record CursorPage(List<ProductDoc> items, String nextCursor, boolean hasMore, Facets facets) {
}
